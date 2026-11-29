from sqlalchemy import text
from typing_extensions import override

from prime_backup.db.migrations import MigrationImplBase
from prime_backup.db.values import FileRole


class MigrationImpl4To5(MigrationImplBase):
	@override
	def _migrate(self):
		# A delta stores the net change from its base, including files it overrides or removes.
		filesets = self.session.execute(text('''
			SELECT delta.id, SUM(COALESCE(file.blob_stored_size, 0) - COALESCE(base_file.blob_stored_size, 0)) AS stored_size
			FROM fileset AS delta
			LEFT JOIN file ON file.fileset_id = delta.id
			LEFT JOIN file AS base_file ON base_file.fileset_id = delta.base_id AND base_file.path = file.path
				AND file.role IN (:delta_override, :delta_remove)
			WHERE delta.base_id > 0
			GROUP BY delta.id
			HAVING stored_size != delta.file_stored_size_sum
		''').bindparams(delta_override=FileRole.delta_override.value, delta_remove=FileRole.delta_remove.value)).fetchall()
		for fileset_id, stored_size in filesets:
			self.session.execute(text('UPDATE fileset SET file_stored_size_sum = :size WHERE id = :id').bindparams(id=fileset_id, size=stored_size))

		backups = self.session.execute(text('''
			SELECT backup.id, base.file_stored_size_sum + delta.file_stored_size_sum AS stored_size
			FROM backup
			JOIN fileset AS base ON base.id = backup.fileset_id_base
			JOIN fileset AS delta ON delta.id = backup.fileset_id_delta
			WHERE backup.file_stored_size_sum != base.file_stored_size_sum + delta.file_stored_size_sum
		''')).fetchall()
		for backup_id, stored_size in backups:
			self.session.execute(text('UPDATE backup SET file_stored_size_sum = :size WHERE id = :id').bindparams(id=backup_id, size=stored_size))

		self.logger.info('Corrected stored size sums for {} filesets and {} backups'.format(len(filesets), len(backups)))
