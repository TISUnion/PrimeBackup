import argparse
import dataclasses
import json
from pathlib import Path
from typing import Optional

from typing_extensions import override

from prime_backup.action.import_backup_action import BackupMetadataNotFound, ImportBackupAction, BackupMetadataInvalid, InvalidImportPath
from prime_backup.cli import cli_utils
from prime_backup.cli.cmd import CliCommandHandlerBase, CommonCommandArgs, CliCommandAdapterBase
from prime_backup.cli.return_codes import ErrorReturnCodes
from prime_backup.constants import constants
from prime_backup.types.standalone_backup_format import StandaloneBackupFormat


@dataclasses.dataclass(frozen=True)
class ImportCommandArgs(CommonCommandArgs):
	input_path: Path
	format: Optional[str]
	auto_meta: bool
	meta_override: Optional[str]


class ImportCommandHandler(CliCommandHandlerBase):
	def __init__(self, args: ImportCommandArgs):
		super().__init__()
		self.args = args

	@override
	def requires_user_config_file(self) -> bool:
		return False

	def handle(self):
		fmt = cli_utils.get_ebf(self.args.input_path, self.args.format)
		self.init_environment_from_args(self.args)

		meta_override: Optional[dict] = None
		if (args_meta_str := self.args.meta_override) is not None:
			try:
				meta_override = json.loads(args_meta_str)
			except ValueError as e:
				self.logger.error('Bad json {!r}: {}'.format(args_meta_str, e))
				ErrorReturnCodes.invalid_argument.sys_exit()
			if not isinstance(meta_override, dict):
				self.logger.error('meta_override should be a dict, but found {}: {!r}'.format(type(meta_override), meta_override))
				ErrorReturnCodes.invalid_argument.sys_exit()

		self.logger.info('Importing backup from {}, format: {}'.format(str(self.args.input_path.as_posix()), fmt.name))
		try:
			ImportBackupAction(self.args.input_path, fmt, ensure_meta=not self.args.auto_meta, meta_override=meta_override).run()
		except BackupMetadataNotFound as e:
			self.logger.error('Import failed due to backup metadata not found: {}'.format(e))
			self.logger.error('Please make sure the file is a valid backup create by Prime Backup. You can also use the optional argument --auto-meta to generate a new metadata automatically')
			ErrorReturnCodes.action_failed.sys_exit()
		except BackupMetadataInvalid as e:
			self.logger.error('Import failed due to invalid backup metadata: {}'.format(e))
			self.logger.error('Please ensure that the backup contains a valid metadata, or use --meta-override to supply valid metadata')
			ErrorReturnCodes.action_failed.sys_exit()
		except InvalidImportPath as e:
			self.logger.error('Import failed: {}'.format(e))
			ErrorReturnCodes.action_failed.sys_exit()


class ImportCommandAdapter(CliCommandAdapterBase):
	@property
	@override
	def command(self) -> str:
		return 'import'

	@property
	@override
	def description(self) -> str:
		return 'Import a backup from the given file. The backup file needs to have a backup metadata file {!r}, or the --auto-meta option need to be supplied'.format(constants.BACKUP_META_FILE_NAME)

	@override
	def build_parser(self, parser: argparse.ArgumentParser):
		parser.add_argument('input', help='The file name of the backup to be imported. Example: my_backup.tar')
		parser.add_argument('-f', '--format', help='The format of the input file. If not given, attempt to infer from the input file name. Options: {}'.format(cli_utils.enum_options(StandaloneBackupFormat)))
		parser.add_argument('--auto-meta', action='store_true', help='If the backup metadata file does not exist, create an auto-generated one based on the file content')
		parser.add_argument('--meta-override', help='An optional json object string. It overrides the metadata of the imported backup, regardless of whether the backup metadata file exists or not')

	@override
	def run(self, args: argparse.Namespace):
		handler = ImportCommandHandler(ImportCommandArgs(
			db_path=Path(args.db),
			config_path=Path(args.config) if args.config is not None else None,
			input_path=Path(args.input),
			format=args.format,
			auto_meta=args.auto_meta,
			meta_override=args.meta_override,
		))
		handler.handle()
