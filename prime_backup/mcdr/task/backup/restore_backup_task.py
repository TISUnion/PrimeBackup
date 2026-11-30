from pathlib import Path
from typing import Optional

from mcdreforged.api.all import CommandSource, RText, RColor
from typing_extensions import override

from prime_backup.action.create_backup_action import CreateBackupAction
from prime_backup.action.export_backup_action_directory import ExportBackupToDirectoryAction
from prime_backup.action.get_backup_action import GetBackupAction
from prime_backup.action.list_backup_action import ListBackupAction
from prime_backup.mcdr.task.basic_task import HeavyTask
from prime_backup.mcdr.text_components import TextComponents
from prime_backup.types.backup_filter import BackupFilter
from prime_backup.types.backup_info import BackupInfo
from prime_backup.types.backup_tags import BackupTags, BackupTagName
from prime_backup.types.operator import Operator, PrimeBackupOperatorNames
from prime_backup.utils import backup_utils, log_utils
from prime_backup.utils.mcdr_utils import click_and_run, mkcmd
from prime_backup.utils.timer import Timer


class RestoreBackupTask(HeavyTask[None]):
	def __init__(self, source: CommandSource, backup_id: Optional[int] = None, needs_confirm: bool = True, fail_soft: bool = False, verify_blob: bool = True, child_to_export: Optional[Path] = None):
		super().__init__(source)
		self.backup_id = backup_id
		self.needs_confirm = needs_confirm
		self.fail_soft = fail_soft
		self.verify_blob = verify_blob
		self.child_to_export = child_to_export
		self.__can_abort = False

	@property
	@override
	def id(self) -> str:
		return 'backup_restore'

	@override
	def is_abort_able(self) -> bool:
		return super().is_abort_able() or self.__can_abort

	@override
	def get_abort_permission(self) -> int:
		return 0  # XXX: configurable? user-only?

	def __countdown_and_stop_server(self, backup: BackupInfo) -> bool:
		for countdown in range(max(0, self.config.restore.countdown_sec), 0, -1):
			self.broadcast(click_and_run(
				RText('!!! ', RColor.red) + self.tr('countdown', countdown, TextComponents.backup_brief(backup, backup_id_fancy=False)),
				self.tr('countdown.hover', TextComponents.command('abort')),
				mkcmd('abort'),
			))

			if self.aborted_event.wait(1):
				self.broadcast(self.get_aborted_text())
				return False

		self.server.stop()
		self.logger.info('Wait for server to stop')
		self.server.wait_until_stop()
		return True

	@override
	def run(self):
		if self.backup_id is None:
			backup_filter = BackupFilter()
			backup_filter.requires_non_temporary_backup()
			candidates = ListBackupAction(backup_filter=backup_filter, limit=1).run()
			if len(candidates) == 0:
				self.reply_tr('no_backup')
				return
			backup = candidates[0]
		else:
			backup = GetBackupAction(self.backup_id).run()

		self.__can_abort = True
		self.broadcast(self.tr('show_backup', TextComponents.backup_brief(backup)))
		if self.needs_confirm:
			if not self.wait_confirm(self.tr('confirm_target')):
				return

		server_was_running = self.server.is_server_running()
		if server_was_running:
			if not self.__countdown_and_stop_server(backup):
				return
		else:
			self.logger.info('Found an already-stopped server')
		self.__can_abort = False

		try:
			timer = Timer()
			restore_path = self.config.restore_path
			if self.config.restore.create_pre_restore_backup and restore_path.exists():
				self.logger.info('Creating backup of existing files to avoid idiot')
				pre_restore_backup = CreateBackupAction(
					Operator.pb(PrimeBackupOperatorNames.pre_restore),
					backup_utils.create_translated_backup_comment('pre_restore', backup.id),
					tags=BackupTags().set(BackupTagName.temporary, True),
					source_path=restore_path,
				).run()
				pre_restore_backup_id = f'#{pre_restore_backup.id}'
			else:
				pre_restore_backup_id = 'N/A'
			cost_backup = timer.get_and_restart()

			self.logger.info('Restoring to backup #{} at path {!r} (fail_soft={}, verify_blob={})'.format(
				backup.id, restore_path.as_posix(), self.fail_soft, self.verify_blob,
			))
			failures = ExportBackupToDirectoryAction(
				backup.id, restore_path,
				restore_mode=True,
				fail_soft=self.fail_soft,
				verify_blob=self.verify_blob,
				retain_patterns=self.config.backup.retain_patterns,
				child_to_export=self.child_to_export,
				recursively_export_child=True,
			).run()
			cost_restore = timer.get_and_restart()
		except Exception as e:
			self.logger.error('Restore to backup #{} failed: {}'.format(backup.id, e))
			if server_was_running:
				self.logger.warning('The server is left stopped due to the failure. Prime Backup will not attempt to restart it automatically')
				self.logger.warning('You can try to fix the issue and perform another restoration, or just start the server manually via MCDR command')
			raise

		if len(failures) > 0:
			self.logger.error('Found {} failures during backup export'.format(len(failures)))
			for line in failures.to_lines():
				self.logger.error(line.to_colored_text())
		self.logger.info('Restore to backup #{} done, cost {}s (backup {}s, restore {}s){}'.format(
			backup.id, round(cost_backup + cost_restore, 2), round(cost_backup, 2), round(cost_restore, 2),
			', starting the server' if server_was_running else ''
		))

		if server_was_running:
			self.server.start()

		with log_utils.open_file_logger('restore') as logger:
			logger.info('{} restored world to backup #{} (date={}, comment={!r}), pre-restore temp backup: {}'.format(
				self.source, backup.id, backup.date_str, backup.comment, pre_restore_backup_id,
			))
