import dataclasses

from typing_extensions import override

from prime_backup.action import Action
from prime_backup.db.access import DbAccess
from prime_backup.db.values import BlobStorageMethod


@dataclasses.dataclass(frozen=True)
class DbOverviewResult:
	db_version: int
	hash_method: str

	blob_count: int
	direct_blob_count: int
	chunked_blob_count: int
	chunk_count: int
	chunk_group_count: int
	chunk_group_chunk_binding_count: int
	blob_chunk_group_binding_count: int

	file_object_count: int  # number of unique file objects (rows in the File table)
	file_object_count_with_blob: int
	file_total_count: int   # total file references across all backups, shared files won't be deduplicated
	fileset_count: int
	backup_count: int

	blob_stored_size_sum: int          # total on-disk stored size of all unique blobs
	blob_raw_size_sum: int             # total raw (uncompressed) size of all unique blobs
	direct_blob_stored_size_sum: int   # stored size of direct blobs
	direct_blob_raw_size_sum: int      # raw size of direct blobs
	chunked_blob_stored_size_sum: int  # stored size of chunked blobs (sum of unique chunk stored sizes)
	chunked_blob_raw_size_sum: int     # raw size of chunked blobs
	chunked_blob_chunk_count: int      # total chunk references across all chunked blobs, shared chunks won't be deduplicated

	chunk_raw_size_sum: int     # total raw size of all unique chunks
	chunk_stored_size_sum: int  # total on-disk stored size of all unique chunks

	pack_count: int
	pack_size_sum: int
	pack_live_size_sum: int
	pack_live_entry_count_sum: int

	file_raw_size_sum: int         # total raw size of all file references across all backups, shared files won't be deduplicated

	db_file_size: int  # size of the SQLite database file on disk


class GetDbOverviewAction(Action[DbOverviewResult]):
	@override
	def run(self) -> DbOverviewResult:
		db_file_size = DbAccess.get_db_file_path().stat().st_size
		with DbAccess.open_session() as session:
			meta = session.get_db_meta()
			blob_stats = session.get_blob_stats_by_storage_method()
			chunk_stats = session.get_chunk_overview_stats()
			pack_stats = session.get_pack_overview_stats()
			return DbOverviewResult(
				db_version=meta.version,
				hash_method=meta.hash_method,

				blob_count=sum(stats.count for stats in blob_stats.values()),
				direct_blob_count=blob_stats[BlobStorageMethod.direct].count,
				chunked_blob_count=blob_stats[BlobStorageMethod.chunked].count,
				chunk_count=chunk_stats.count,
				chunk_group_count=session.get_chunk_group_count(),
				chunk_group_chunk_binding_count=session.get_chunk_group_chunk_binding_count(),
				blob_chunk_group_binding_count=session.get_blob_chunk_group_binding_count(),

				file_object_count=session.get_file_object_count(),
				file_object_count_with_blob=session.get_file_object_count_with_blob(),
				file_total_count=session.get_file_total_count(),
				fileset_count=session.get_fileset_count(),
				backup_count=session.get_backup_count(),

				blob_stored_size_sum=sum(ss.stored_size for ss in blob_stats.values()),
				blob_raw_size_sum=sum(ss.raw_size for ss in blob_stats.values()),
				direct_blob_stored_size_sum=blob_stats[BlobStorageMethod.direct].stored_size,
				direct_blob_raw_size_sum=blob_stats[BlobStorageMethod.direct].raw_size,
				chunked_blob_stored_size_sum=blob_stats[BlobStorageMethod.chunked].stored_size,
				chunked_blob_raw_size_sum=blob_stats[BlobStorageMethod.chunked].raw_size,
				chunked_blob_chunk_count=session.get_chunked_blob_chunk_count(),
				chunk_raw_size_sum=chunk_stats.raw_size_sum,
				chunk_stored_size_sum=chunk_stats.stored_size_sum,
				pack_count=pack_stats.pack_count,
				pack_size_sum=pack_stats.size_sum,
				pack_live_size_sum=pack_stats.live_size_sum,
				pack_live_entry_count_sum=pack_stats.live_entry_count_sum,
				file_raw_size_sum=session.get_file_total_raw_size_sum(),

				db_file_size=db_file_size,
			)
