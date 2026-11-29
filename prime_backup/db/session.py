import contextlib
import dataclasses
import functools
import sqlite3
import string
from pathlib import Path
from typing import Optional, Sequence, Dict, Iterator, Set, Generator, Iterable, Tuple, Any, Type, TYPE_CHECKING
from typing import TypeVar, List

from sqlalchemy import select, delete, desc, func, Select, JSON, text, or_, not_, and_, exists, Row, update, inspect, ColumnElement, insert
from sqlalchemy.orm import Session, Mapper, InstrumentedAttribute
from typing_extensions import overload, Union, TypedDict, Unpack, NotRequired

from prime_backup.db import schema, db_constants
from prime_backup.db.db_features import DbFeatures
from prime_backup.db.values import FileRole, BackupTagDict, OffsetChunk, OffsetChunkGroup, BlobStorageMethod, ChunkGroupChunkBindingIdentifier, BlobChunkGroupBindingIdentifier, FileIdentifier
from prime_backup.exceptions import BackupNotFound, BackupFileNotFound, BlobHashNotFound, PrimeBackupError, FilesetNotFound, FilesetFileNotFound, BlobIdNotFound, ChunkHashNotFound, ChunkIdNotFound, ChunkGroupChunkBindingNotFound, BlobChunkGroupBindingNotFound, ChunkGroupIdNotFound, ChunkGroupHashNotFound, PackIdNotFound
from prime_backup.types.backup_filter import BackupFilter, BackupTagFilter, BackupSortOrder
from prime_backup.types.pack_info import PackEntryInfo
from prime_backup.utils import collection_utils, db_utils, validation_utils

if TYPE_CHECKING:
	from sqlalchemy.sql.type_api import TypeEngine
	from prime_backup.db.rows import ChunkRow, OffsetChunkRow
	from prime_backup.types.chunker import PrettyChunk


_T = TypeVar('_T')
_TP = TypeVar('_TP', bound=Tuple[Any, ...])


class UnsupportedDatabaseOperation(PrimeBackupError):
	pass


def _ensure_hex_str(s: str):
	for c in s:
		if c not in string.hexdigits:
			raise ValueError(f'invalid hex string {s!r}')


# make type checker happy
def _list_it(seq: Sequence[_T]) -> List[_T]:
	if not isinstance(seq, list):
		seq = list(seq)
	return seq


def _drop_none(seq: Iterable[Optional[_T]]) -> Iterable[_T]:
	return (item for item in seq if item is not None)


def _int_or_0(value: Optional[int]) -> int:
	if value is None:
		return 0
	return int(value)


def _ensure_not_none(value: Optional[_T]) -> _T:
	if value is None:
		raise ValueError('value is None')
	return value


class DbSession:
	def __init__(self, session: Session, db_path: Optional[Path] = None):
		self.session = session
		self.db_path = db_path

		# the limit in old sqlite (https://www.sqlite.org/limits.html#max_variable_number)
		self.__safe_var_limit = 999 - 20

	@classmethod
	@functools.lru_cache(None)
	def __get_schema_column_fields(cls, typ: Type[schema.Base]) -> List[Tuple[str, 'TypeEngine']]:
		mapper: Mapper = inspect(typ)
		return [
			(col_attr.key, col_attr.columns[0].type)
			for col_attr in mapper.column_attrs
		]

	@classmethod
	def __validate_int_fields_range(cls, obj: schema.Base):
		from sqlalchemy import Integer, BigInteger
		for col_name, col_type in cls.__get_schema_column_fields(type(obj)):
			def bad_msg() -> str:
				return f'bad field {col_name} for {obj!r}'
			value = getattr(obj, col_name, None)
			if not isinstance(value, int):
				continue
			if isinstance(col_type, BigInteger):
				validation_utils.validate_int64(value, bad_msg)
			elif isinstance(col_type, Integer):
				validation_utils.validate_int32(value, bad_msg)

	@classmethod
	def __get_hash_hex_bounds(cls, prefix: str) -> Tuple[str, Optional[str]]:
		is_odd = len(prefix) % 2 != 0
		pad = '0' if is_odd else ''
		lower = prefix + pad

		val = int(prefix, 16)
		if val == 16 ** len(prefix) - 1:  # all 'f'
			return lower, None

		upper_hex = format(val + 1, f'0{len(prefix)}x')
		return lower, upper_hex + pad

	@classmethod
	def __get_hash_prefix_conditions(cls, hash_prefix: str, row: InstrumentedAttribute[str]) -> List[ColumnElement]:
		_ensure_hex_str(hash_prefix)
		lower, upper = cls.__get_hash_hex_bounds(hash_prefix)
		conditions = [row >= lower]
		if upper is not None:
			conditions.append(row < upper)
		return conditions

	# ========================= General Database Operations =========================

	def add(self, obj: schema.Base):
		self.session.add(obj)

	def expunge(self, obj: schema.Base):
		self.session.expunge(obj)

	def expunge_all(self):
		self.session.expunge_all()

	def flush(self):
		self.session.flush()

	def flush_and_expunge_all(self):
		self.flush()
		self.expunge_all()

	def commit(self):
		self.session.commit()

	@contextlib.contextmanager
	def no_auto_flush(self) -> Generator[None, None, None]:
		with self.session.no_autoflush:
			yield

	def vacuum(self, into_file: Optional[str] = None, allow_vacuum_into_fallback: bool = True):
		# https://www.sqlite.org/lang_vacuum.html
		if into_file is not None:
			if DbFeatures.supports_vacuum_into():
				self.session.execute(text('VACUUM INTO :into_file').bindparams(into_file=str(into_file)))
			elif allow_vacuum_into_fallback:
				if self.db_path is None:
					raise RuntimeError('db_path undefined')
				db_utils.vacuum_into_via_backup_api(self.db_path, Path(into_file))
			else:
				raise UnsupportedDatabaseOperation('current sqlite version {} does not support "VACUUM INTO" statement'.format(sqlite3.sqlite_version))
		else:
			self.session.execute(text('VACUUM'))

	# ==================================== Pack ====================================

	class CreatePackKwargs(TypedDict):
		size: int
		entry_count: int
		live_size: int
		live_entry_count: int

	def create_and_add_pack(self, **kwargs: Unpack[CreatePackKwargs]) -> schema.Pack:
		pack = schema.Pack(**kwargs)
		# self.__validate_int_fields_range(pack)
		self.add(pack)
		return pack

	def get_pack_by_id_opt(self, pack_id: int) -> Optional[schema.Pack]:
		return self.session.get(schema.Pack, pack_id)

	def get_pack_by_id(self, pack_id: int) -> schema.Pack:
		pack = self.get_pack_by_id_opt(pack_id)
		if pack is None:
			raise PackIdNotFound(pack_id)
		return pack

	def get_packs_by_ids(self, pack_ids: List[int]) -> Dict[int, Optional[schema.Pack]]:
		result: Dict[int, Optional[schema.Pack]] = {pack_id: None for pack_id in pack_ids}
		for view in collection_utils.slicing_iterate(pack_ids, self.__safe_var_limit):
			for pack in self.session.execute(select(schema.Pack).where(schema.Pack.id.in_(view))).scalars().all():
				result[pack.id] = pack
		return result

	def list_packs(self, limit: Optional[int] = None, offset: Optional[int] = None) -> List[schema.Pack]:
		s = select(schema.Pack)
		if limit is not None:
			s = s.limit(limit)
		if offset is not None:
			s = s.offset(offset)
		return _list_it(self.session.execute(s).scalars().all())

	def iterate_pack_batch(self, *, batch_size: int) -> Iterator[List[schema.Pack]]:
		limit, offset = batch_size, 0
		while True:
			packs = self.list_packs(limit=limit, offset=offset)
			if len(packs) == 0:
				break
			yield packs
			offset += limit

	def get_pack_count(self) -> int:
		return _int_or_0(self.session.execute(select(func.count()).select_from(schema.Pack)).scalar_one())

	def get_all_pack_ids(self) -> List[int]:
		return _list_it(self.session.execute(select(schema.Pack.id)).scalars().all())

	@dataclasses.dataclass(frozen=True)
	class PackOverviewStats:
		pack_count: int
		size_sum: int
		live_size_sum: int
		live_entry_count_sum: int

	def get_pack_overview_stats(self) -> PackOverviewStats:
		pack_count, size_sum, live_size_sum, live_entry_count_sum = self.session.execute(select(
			func.count(schema.Pack.id),
			func.sum(schema.Pack.size),
			func.sum(schema.Pack.live_size),
			func.sum(schema.Pack.live_entry_count),
		)).one()
		return self.PackOverviewStats(
			pack_count=_int_or_0(pack_count),
			size_sum=_int_or_0(size_sum),
			live_size_sum=_int_or_0(live_size_sum),
			live_entry_count_sum=_int_or_0(live_entry_count_sum),
		)

	@dataclasses.dataclass(frozen=True)
	class PackLiveStats:
		live_size: int
		live_entry_count: int

	def get_pack_live_stats_by_ids(self, pack_ids: List[int]) -> Dict[int, 'DbSession.PackLiveStats']:
		result = {
			pack_id: self.PackLiveStats(live_size=0, live_entry_count=0)
			for pack_id in pack_ids
		}
		for view in collection_utils.slicing_iterate(pack_ids, self.__safe_var_limit):
			rows = self.session.execute(
				select(
					schema.Chunk.pack_id,
					func.sum(schema.Chunk.stored_size),
					func.count(schema.Chunk.id),
				).
				where(schema.Chunk.pack_id.in_(view)).
				group_by(schema.Chunk.pack_id)
			).all()
			for pack_id, live_size, live_entry_count in rows:
				result[pack_id] = self.PackLiveStats(
					live_size=_int_or_0(live_size),
					live_entry_count=_int_or_0(live_entry_count),
				)
		return result

	def get_live_entries_by_pack_id(self, pack_id: int) -> List[PackEntryInfo]:
		return [
			PackEntryInfo(pack_id=chunk.pack_id, offset=chunk.pack_offset, size=chunk.stored_size, chunk_id=chunk.id)
			for chunk in self.session.execute(
				select(schema.Chunk).
				where(schema.Chunk.pack_id == pack_id).
				order_by(schema.Chunk.pack_offset)
			).scalars().all()
		]

	def get_live_chunks_by_pack_id(self, pack_id: int) -> List[schema.Chunk]:
		return _list_it(self.session.execute(
			select(schema.Chunk).
			where(schema.Chunk.pack_id == pack_id).
			order_by(schema.Chunk.pack_offset)
		).scalars().all())

	def delete_pack(self, pack: schema.Pack):
		self.session.delete(pack)

	# ==================================== DbMeta ====================================

	def get_db_meta(self) -> schema.DbMeta:
		meta: Optional[schema.DbMeta] = self.session.get(schema.DbMeta, db_constants.DB_MAGIC_INDEX)
		if meta is None:
			raise ValueError('None db meta')
		return meta

	# ===================================== Blob =====================================

	class CreateBlobKwargs(TypedDict):
		storage_method: int
		hash: str
		compress: str
		raw_size: int
		stored_size: int

	@classmethod
	def create_blob(cls, **kwargs: Unpack[CreateBlobKwargs]) -> schema.Blob:
		blob = schema.Blob(**kwargs)
		# cls.__validate_int_fields_range(blob)
		return blob

	def create_and_add_blob(self, **kwargs: Unpack[CreateBlobKwargs]) -> schema.Blob:
		blob = self.create_blob(**kwargs)
		self.add(blob)
		return blob

	def get_blob_count(self) -> int:
		return _int_or_0(self.session.execute(select(func.count()).select_from(schema.Blob)).scalar_one())

	def get_blob_by_hash_opt(self, h: str) -> Optional[schema.Blob]:
		return self.session.execute(
	        select(schema.Blob).where(schema.Blob.hash == h)
	    ).scalars().one_or_none()

	def get_blob_by_hash(self, h: str) -> schema.Blob:
		blob = self.get_blob_by_hash_opt(h)
		if blob is None:
			raise BlobHashNotFound(h)
		return blob

	def get_blob_by_id_opt(self, blob_id: int) -> Optional[schema.Blob]:
		return self.session.get(schema.Blob, blob_id)

	def get_blob_by_id(self, blob_id: int) -> schema.Blob:
		blob = self.get_blob_by_id_opt(blob_id)
		if blob is None:
			raise BlobIdNotFound(blob_id)
		return blob

	def get_blobs_by_ids(self, blob_ids: List[int]) -> Dict[int, Optional[schema.Blob]]:
		"""
		:return: a dict, id -> optional blob. All given ids are in the dict
		"""
		result: Dict[int, Optional[schema.Blob]] = {blob_id: None for blob_id in blob_ids}
		for view in collection_utils.slicing_iterate(blob_ids, self.__safe_var_limit):
			blob: schema.Blob
			for blob in self.session.execute(select(schema.Blob).where(schema.Blob.id.in_(view))).scalars().all():
				result[blob.id] = blob
		return result

	def get_blobs_by_hashes_opt(self, hashes: List[str]) -> Dict[str, Optional[schema.Blob]]:
		"""
		:return: a dict, hash -> optional blob. All given hashes are in the dict
		"""
		result: Dict[str, Optional[schema.Blob]] = {h: None for h in hashes}
		for view in collection_utils.slicing_iterate(hashes, self.__safe_var_limit):
			for blob in self.session.execute(select(schema.Blob).where(schema.Blob.hash.in_(view))).scalars().all():
				result[blob.hash] = blob
		return result

	def get_blob_ids_by_hashes_opt(self, hashes: List[str]) -> Dict[str, Optional[int]]:
		"""
		:return: a dict, hash -> optional blob id. All given hashes are in the dict
		"""
		result: Dict[str, Optional[int]] = {h: None for h in hashes}
		for view in collection_utils.slicing_iterate(hashes, self.__safe_var_limit):
			for blob_hash, blob_id in self.session.execute(
					select(schema.Blob.hash, schema.Blob.id).
					where(schema.Blob.hash.in_(view))
			).all():
				result[blob_hash] = blob_id
		return result

	def get_blobs_by_hashes(self, hashes: List[str]) -> Dict[str, schema.Blob]:
		"""
		:return: a dict, hash -> blob. All given hashes are in the dict
		"""
		result: Dict[str, schema.Blob] = {}
		for blob_hash, blob in self.get_blobs_by_hashes_opt(hashes).items():
			if blob is None:
				raise BlobHashNotFound(blob_hash)
			result[blob_hash] = blob
		return result

	def list_blobs(self, limit: Optional[int] = None, offset: Optional[int] = None) -> List[schema.Blob]:
		s = select(schema.Blob)
		if limit is not None:
			s = s.limit(limit)
		if offset is not None:
			s = s.offset(offset)
		return _list_it(self.session.execute(s).scalars().all())

	def list_blobs_by_storage_method(self, storage_method: 'BlobStorageMethod') -> List[schema.Blob]:
		return _list_it(self.session.execute(
			select(schema.Blob).where(schema.Blob.storage_method == storage_method.value)
		).scalars().all())

	def list_blob_with_hash_prefix(self, hash_prefix: str, limit: int) -> List[schema.Blob]:
		s = select(schema.Blob).where(*self.__get_hash_prefix_conditions(hash_prefix, schema.Blob.hash)).limit(limit)
		return _list_it(self.session.execute(s).scalars().all())

	def iterate_blob_batch(self, *, batch_size: int) -> Iterator[List[schema.Blob]]:
		limit, offset = batch_size, 0
		while True:
			blobs = self.list_blobs(limit=limit, offset=offset)
			if len(blobs) == 0:
				break
			yield blobs
			offset += limit

	def get_all_blob_hashes(self) -> List[str]:
		return _list_it(self.session.execute(select(schema.Blob.hash)).scalars().all())

	def has_blob_with_size(self, raw_size: int) -> bool:
		q = self.session.query(schema.Blob).filter_by(raw_size=raw_size).exists()
		return self.session.query(q).scalar()

	def has_blob_with_size_batched(self, sizes: List[int]) -> Dict[int, bool]:
		result = {s: False for s in sizes}
		for view in collection_utils.slicing_iterate(sizes, self.__safe_var_limit):
			for size in self.session.execute(select(schema.Blob.raw_size).where(schema.Blob.raw_size.in_(view)).distinct()).scalars().all():
				result[size] = True
		return result

	def get_blob_stored_size_sum(self) -> int:
		return _int_or_0(self.session.execute(func.sum(schema.Blob.stored_size).select()).scalar_one())

	def get_direct_blob_stored_size_sum(self) -> int:
		return _int_or_0(self.session.execute(
			func.sum(schema.Blob.stored_size).select().
			where(schema.Blob.storage_method == BlobStorageMethod.direct.value)
		).scalar_one())

	def get_direct_blob_raw_size_sum(self) -> int:
		return _int_or_0(self.session.execute(
			func.sum(schema.Blob.raw_size).select().
			where(schema.Blob.storage_method == BlobStorageMethod.direct.value)
		).scalar_one())

	def get_chunk_blob_stored_size_sum(self) -> int:
		return _int_or_0(self.session.execute(
			func.sum(schema.Blob.stored_size).select().
			where(schema.Blob.storage_method == BlobStorageMethod.chunked.value)
		).scalar_one())

	def get_chunk_blob_raw_size_sum(self) -> int:
		return _int_or_0(self.session.execute(
			func.sum(schema.Blob.raw_size).select().
			where(schema.Blob.storage_method == BlobStorageMethod.chunked.value)
		).scalar_one())

	@dataclasses.dataclass(frozen=True)
	class BlobStorageMethodStats:
		count: int
		raw_size: int
		stored_size: int

	def get_blob_stats_by_storage_method(self) -> Dict[BlobStorageMethod, BlobStorageMethodStats]:
		rows: Sequence[Row[Tuple[int, int, int, int]]] = self.session.execute(
			select(
				schema.Blob.storage_method,
				func.count(schema.Blob.id),
				func.sum(schema.Blob.raw_size),
				func.sum(schema.Blob.stored_size),
			).group_by(schema.Blob.storage_method)
		).all()

		result = {bsm: self.BlobStorageMethodStats(0, 0, 0) for bsm in BlobStorageMethod}
		for storage_method, count, raw_size_sum, stored_size_sum in rows:
			try:
				bsm = BlobStorageMethod(storage_method)
			except (KeyError, ValueError):
				bsm = BlobStorageMethod.unknown
			result[bsm] = self.BlobStorageMethodStats(
				count=result[bsm].count + _int_or_0(count),
				raw_size=result[bsm].raw_size + _int_or_0(raw_size_sum),
				stored_size=result[bsm].stored_size + _int_or_0(stored_size_sum),
			)
		return result

	def get_blob_store_fs_file_size_sum(self) -> int:
		return self.get_direct_blob_stored_size_sum() + self.get_pack_overview_stats().size_sum

	def get_blob_raw_size_sum(self) -> int:
		return _int_or_0(self.session.execute(func.sum(schema.Blob.raw_size).select()).scalar_one())

	def delete_blob(self, blob: schema.Blob):
		self.session.delete(blob)

	def delete_blobs_by_ids(self, blob_ids: List[int]):
		for view in collection_utils.slicing_iterate(blob_ids, self.__safe_var_limit):
			self.session.execute(delete(schema.Blob).where(schema.Blob.id.in_(view)))

	def filtered_orphan_blob_hashes(self, hashes: List[str]) -> List[str]:
		good_hashes: Set[str] = set()
		for view in collection_utils.slicing_iterate(hashes, self.__safe_var_limit):
			good_hashes.update(_drop_none(
				self.session.execute(
					select(schema.File.blob_hash).
					where(schema.File.blob_hash.in_(view)).
					distinct()
				).scalars().all()
			))
		return [
			blob_hash for blob_hash in hashes
			if blob_hash not in good_hashes
		]

	def calc_chunked_blob_stored_size_sum(self, blob_id: int) -> int:
		return _int_or_0(self.session.execute(
			select(func.sum(schema.Chunk.stored_size)).
			where(schema.Chunk.id.in_(
				select(schema.ChunkGroupChunkBinding.chunk_id).
				join(schema.BlobChunkGroupBinding, schema.BlobChunkGroupBinding.chunk_group_id == schema.ChunkGroupChunkBinding.chunk_group_id).
				where(schema.BlobChunkGroupBinding.blob_id == blob_id).
				distinct()
			))
		).scalar_one())

	# ===================================== Chunk =====================================

	class CreateChunkKwargs(TypedDict):
		hash: str
		compress: str
		raw_size: int
		stored_size: int
		pack_id: int
		pack_offset: int

	__CHUNK_INSERT_FIELD_COUNT = len(schema.Chunk.__table__.columns) - 1

	@classmethod
	def create_chunk(cls, **kwargs: Unpack[CreateChunkKwargs]) -> schema.Chunk:
		chunk = schema.Chunk(**kwargs)
		# cls.__validate_int_fields_range(chunk)
		return chunk

	def create_and_add_chunk(self, **kwargs: Unpack[CreateChunkKwargs]) -> schema.Chunk:
		chunk = self.create_chunk(**kwargs)
		self.add(chunk)
		return chunk

	def insert_chunks(self, rows: List[CreateChunkKwargs]) -> Dict[str, int]:
		if len(rows) == 0:
			return {}

		hashes: List[str] = [row['hash'] for row in rows]
		hash_to_id: Dict[str, int] = {}
		if DbFeatures.supports_returning():
			for row_page in collection_utils.slicing_iterate(rows, self.__safe_var_limit // self.__CHUNK_INSERT_FIELD_COUNT):
				for chunk_hash, chunk_id in self.session.execute(
						insert(schema.Chunk).
						returning(schema.Chunk.hash, schema.Chunk.id),
						row_page,
				).all():
					hash_to_id[chunk_hash] = chunk_id
		else:
			for row_page in collection_utils.slicing_iterate(rows, self.__safe_var_limit // self.__CHUNK_INSERT_FIELD_COUNT):
				self.session.execute(insert(schema.Chunk), row_page)
			for hash_page in collection_utils.slicing_iterate(hashes, self.__safe_var_limit):
				for chunk_hash, chunk_id in self.session.execute(
						select(schema.Chunk.hash, schema.Chunk.id).
						where(schema.Chunk.hash.in_(hash_page))
				).all():
					hash_to_id[chunk_hash] = chunk_id

		if len(hash_to_id) != len(set(hashes)):
			missing_hashes = sorted(set(hashes) - set(hash_to_id.keys()))
			raise RuntimeError('failed to query inserted chunk ids, missing hashes: {}'.format(missing_hashes))
		return hash_to_id

	def get_chunk_count(self) -> int:
		return _int_or_0(self.session.execute(select(func.count()).select_from(schema.Chunk)).scalar_one())

	def get_chunk_by_id_opt(self, chunk_id: int) -> Optional[schema.Chunk]:
		return self.session.execute(
			select(schema.Chunk).
			where(schema.Chunk.id == chunk_id)
		).scalars().one_or_none()

	def get_chunk_by_id(self, chunk_id: int) -> schema.Chunk:
		chunk = self.get_chunk_by_id_opt(chunk_id)
		if chunk is None:
			raise ChunkIdNotFound(chunk_id)
		return chunk

	def get_chunk_by_hash_opt(self, h: str) -> Optional[schema.Chunk]:
		return self.session.execute(
	        select(schema.Chunk).where(schema.Chunk.hash == h)
	    ).scalars().one_or_none()

	def get_chunk_by_hash(self, h: str) -> schema.Chunk:
		chunk = self.get_chunk_by_hash_opt(h)
		if chunk is None:
			raise ChunkHashNotFound(h)
		return chunk

	def get_chunks_by_ids_opt(self, chunk_ids: List[int]) -> Dict[int, Optional[schema.Chunk]]:
		"""
		:return: a dict, id -> optional chunk. All given ids are in the dict
		"""
		result: Dict[int, Optional[schema.Chunk]] = {chunk_id: None for chunk_id in chunk_ids}
		for view in collection_utils.slicing_iterate(chunk_ids, self.__safe_var_limit):
			chunk: schema.Chunk
			for chunk in self.session.execute(select(schema.Chunk).where(schema.Chunk.id.in_(view))).scalars().all():
				result[chunk.id] = chunk
		return result

	def get_chunks_by_hashes_opt(self, hashes: List[str]) -> Dict[str, Optional[schema.Chunk]]:
		"""
		:return: a dict, hash -> optional chunk. All given hashes are in the dict
		"""
		result: Dict[str, Optional[schema.Chunk]] = {h: None for h in hashes}
		for view in collection_utils.slicing_iterate(hashes, self.__safe_var_limit):
			chunk: schema.Chunk
			for chunk in self.session.execute(select(schema.Chunk).where(schema.Chunk.hash.in_(view))).scalars().all():
				result[chunk.hash] = chunk
		return result

	def get_chunk_raw_size_sum(self) -> int:
		return _int_or_0(self.session.execute(func.sum(schema.Chunk.raw_size).select()).scalar_one())

	def get_chunk_stored_size_sum(self) -> int:
		return _int_or_0(self.session.execute(func.sum(schema.Chunk.stored_size).select()).scalar_one())

	@dataclasses.dataclass(frozen=True)
	class ChunkOverviewStats:
		count: int
		stored_size_sum: int
		raw_size_sum: int

	def get_chunk_overview_stats(self) -> ChunkOverviewStats:
		count, stored_size_sum, raw_size_sum = self.session.execute(select(
			func.count(schema.Chunk.id),
			func.sum(schema.Chunk.stored_size),
			func.sum(schema.Chunk.raw_size)
		)).one()
		return self.ChunkOverviewStats(
			count=_int_or_0(count),
			stored_size_sum=_int_or_0(stored_size_sum),
			raw_size_sum=_int_or_0(raw_size_sum),
		)

	def list_chunks(self, limit: Optional[int] = None, offset: Optional[int] = None) -> List[schema.Chunk]:
		s = select(schema.Chunk)
		if limit is not None:
			s = s.limit(limit)
		if offset is not None:
			s = s.offset(offset)
		return _list_it(self.session.execute(s).scalars().all())

	def list_chunk_with_hash_prefix(self, hash_prefix: str, limit: int) -> List[schema.Chunk]:
		s = select(schema.Chunk).where(*self.__get_hash_prefix_conditions(hash_prefix, schema.Chunk.hash)).limit(limit)
		return _list_it(self.session.execute(s).scalars().all())

	def iterate_chunk_batch(self, *, batch_size: int) -> Iterator[List[schema.Chunk]]:
		limit, offset = batch_size, 0
		while True:
			chunks = self.list_chunks(limit=limit, offset=offset)
			if len(chunks) == 0:
				break
			yield chunks
			offset += limit

	def filtered_orphan_chunk_ids(self, chunk_ids: List[int]) -> List[int]:
		good_chunk_ids: Set[int] = set()
		for view in collection_utils.slicing_iterate(chunk_ids, self.__safe_var_limit):
			good_chunk_ids.update(
				self.session.execute(
					select(schema.ChunkGroupChunkBinding.chunk_id).
					where(schema.ChunkGroupChunkBinding.chunk_id.in_(view)).
					distinct()
				).scalars().all()
			)
		return [
			chunk_id for chunk_id in chunk_ids
			if chunk_id not in good_chunk_ids
		]

	def delete_chunks_by_ids(self, chunk_ids: List[int]):
		for view in collection_utils.slicing_iterate(chunk_ids, self.__safe_var_limit):
			self.session.execute(delete(schema.Chunk).where(schema.Chunk.id.in_(view)))

	# ===================================== ChunkGroup =====================================

	class CreateChunkGroupKwargs(TypedDict):
		hash: str
		chunk_count: int
		chunk_raw_size_sum: int
		chunk_stored_size_sum: int

	@classmethod
	def create_chunk_group(cls, **kwargs: Unpack[CreateChunkGroupKwargs]) -> schema.ChunkGroup:
		chunk_group = schema.ChunkGroup(**kwargs)
		# cls.__validate_int_fields_range(chunk_group)
		return chunk_group

	def create_and_add_chunk_group(self, **kwargs: Unpack[CreateChunkGroupKwargs]) -> schema.ChunkGroup:
		chunk_group = self.create_chunk_group(**kwargs)
		self.add(chunk_group)
		return chunk_group

	def get_chunk_group_count(self) -> int:
		return _int_or_0(self.session.execute(select(func.count()).select_from(schema.ChunkGroup)).scalar_one())

	def get_chunk_group_by_id_opt(self, chunk_group_id: int) -> Optional[schema.ChunkGroup]:
		return self.session.get(schema.ChunkGroup, chunk_group_id)

	def get_chunk_group_by_id(self, chunk_group_id: int) -> schema.ChunkGroup:
		chunk_group = self.get_chunk_group_by_id_opt(chunk_group_id)
		if chunk_group is None:
			raise ChunkGroupIdNotFound(chunk_group_id)
		return chunk_group

	def get_chunk_group_by_hash_opt(self, h: str) -> Optional[schema.ChunkGroup]:
		return self.session.execute(
	        select(schema.ChunkGroup).where(schema.ChunkGroup.hash == h)
	    ).scalars().one_or_none()

	def get_chunk_group_by_hash(self, h: str) -> schema.ChunkGroup:
		chunk_group = self.get_chunk_group_by_hash_opt(h)
		if chunk_group is None:
			raise ChunkGroupHashNotFound(h)
		return chunk_group

	def get_chunk_groups_by_ids_opt(self, chunk_group_ids: List[int]) -> Dict[int, Optional[schema.ChunkGroup]]:
		"""
		:return: a dict, id -> optional chunk group. All given ids are in the dict
		"""
		result: Dict[int, Optional[schema.ChunkGroup]] = {chunk_group_id: None for chunk_group_id in chunk_group_ids}
		for view in collection_utils.slicing_iterate(chunk_group_ids, self.__safe_var_limit):
			chunk_group: schema.ChunkGroup
			for chunk_group in self.session.execute(select(schema.ChunkGroup).where(schema.ChunkGroup.id.in_(view))).scalars().all():
				result[chunk_group.id] = chunk_group
		return result

	def get_chunk_groups_by_hashes_opt(self, hashes: List[str]) -> Dict[str, Optional[schema.ChunkGroup]]:
		"""
		:return: a dict, hash -> optional chunk group. All given hashes are in the dict
		"""
		result: Dict[str, Optional[schema.ChunkGroup]] = {h: None for h in hashes}
		for view in collection_utils.slicing_iterate(hashes, self.__safe_var_limit):
			for chunk_group in self.session.execute(select(schema.ChunkGroup).where(schema.ChunkGroup.hash.in_(view))).scalars().all():
				result[chunk_group.hash] = chunk_group
		return result

	def get_chunk_group_ids_by_hashes_opt(self, hashes: List[str]) -> Dict[str, Optional[int]]:
		"""
		:return: a dict, hash -> optional chunk group id. All given hashes are in the dict
		"""
		result: Dict[str, Optional[int]] = {h: None for h in hashes}
		for view in collection_utils.slicing_iterate(hashes, self.__safe_var_limit):
			for chunk_group_hash, chunk_group_id in self.session.execute(
					select(schema.ChunkGroup.hash, schema.ChunkGroup.id).
					where(schema.ChunkGroup.hash.in_(view))
			).all():
				result[chunk_group_hash] = chunk_group_id
		return result

	def list_chunk_groups(self, limit: Optional[int] = None, offset: Optional[int] = None) -> List[schema.ChunkGroup]:
		s = select(schema.ChunkGroup)
		if limit is not None:
			s = s.limit(limit)
		if offset is not None:
			s = s.offset(offset)
		return _list_it(self.session.execute(s).scalars().all())

	def list_chunk_group_with_hash_prefix(self, hash_prefix: str, limit: int) -> List[schema.ChunkGroup]:
		s = select(schema.ChunkGroup).where(*self.__get_hash_prefix_conditions(hash_prefix, schema.ChunkGroup.hash)).limit(limit)
		return _list_it(self.session.execute(s).scalars().all())

	def iterate_chunk_group_batch(self, *, batch_size: int) -> Iterator[List[schema.ChunkGroup]]:
		limit, offset = batch_size, 0
		while True:
			chunk_groups = self.list_chunk_groups(limit=limit, offset=offset)
			if len(chunk_groups) == 0:
				break
			yield chunk_groups
			offset += limit

	def filtered_orphan_chunk_group_ids(self, chunk_group_ids: List[int]) -> List[int]:
		good_chunk_group_ids: Set[int] = set()
		for view in collection_utils.slicing_iterate(chunk_group_ids, self.__safe_var_limit):
			good_chunk_group_ids.update(
				self.session.execute(
					select(schema.BlobChunkGroupBinding.chunk_group_id).
					where(schema.BlobChunkGroupBinding.chunk_group_id.in_(view)).
					distinct()
				).scalars().all()
			)
		return [
			chunk_id for chunk_id in chunk_group_ids
			if chunk_id not in good_chunk_group_ids
		]

	def delete_chunk_groups_by_ids(self, chunk_group_ids: List[int]):
		for view in collection_utils.slicing_iterate(chunk_group_ids, self.__safe_var_limit):
			self.session.execute(delete(schema.ChunkGroup).where(schema.ChunkGroup.id.in_(view)))

	def delete_all_chunk_groups(self):
		self.session.execute(delete(schema.ChunkGroup))

	def calc_chunk_group_stored_size_sum(self, chunk_group_id: int) -> int:
		return _int_or_0(self.session.execute(
			select(func.sum(schema.Chunk.stored_size)).
			where(schema.Chunk.id.in_(
				select(schema.ChunkGroupChunkBinding.chunk_id).
				where(schema.ChunkGroupChunkBinding.chunk_group_id == chunk_group_id).
				distinct()
			))
		).scalar_one())

	# ===================================== ChunkGroupChunkBinding =====================================

	class CreateChunkGroupChunkBindingKwargs(TypedDict):
		chunk_group_id: int
		chunk_offset: int
		chunk_id: int

	__CHUNK_GROUP_CHUNK_BINDING_INSERT_FIELD_COUNT = len(schema.ChunkGroupChunkBinding.__table__.columns)

	@classmethod
	def create_chunk_group_chunk_binding(cls, **kwargs: Unpack[CreateChunkGroupChunkBindingKwargs]) -> schema.ChunkGroupChunkBinding:
		cgc = schema.ChunkGroupChunkBinding(**kwargs)
		# cls.__validate_int_fields_range(cgc)
		return cgc

	def create_and_add_chunk_group_chunk_binding(self, **kwargs: Unpack[CreateChunkGroupChunkBindingKwargs]) -> schema.ChunkGroupChunkBinding:
		cgc = self.create_chunk_group_chunk_binding(**kwargs)
		self.add(cgc)
		return cgc

	def insert_chunk_group_chunk_bindings(self, rows: List[CreateChunkGroupChunkBindingKwargs]):
		if len(rows) == 0:
			return
		for view in collection_utils.slicing_iterate(rows, self.__safe_var_limit // self.__CHUNK_GROUP_CHUNK_BINDING_INSERT_FIELD_COUNT):
			self.session.execute(insert(schema.ChunkGroupChunkBinding), view)

	def get_chunk_group_chunk_bindings_opt(self, identifiers: List[ChunkGroupChunkBindingIdentifier]) -> Dict[ChunkGroupChunkBindingIdentifier, Optional[schema.ChunkGroupChunkBinding]]:
		"""
		All given identifiers are in the dict
		"""
		result: Dict[ChunkGroupChunkBindingIdentifier, Optional[schema.ChunkGroupChunkBinding]] = {id_: None for id_ in identifiers}
		for view in collection_utils.slicing_iterate(identifiers, self.__safe_var_limit // 2):
			conditions = []
			for identifier in view:
				conditions.append(and_(
					schema.ChunkGroupChunkBinding.chunk_group_id == identifier.chunk_group_id,
					schema.ChunkGroupChunkBinding.chunk_offset == identifier.chunk_offset
				))
			combined_condition = or_(*conditions)
			for binding in self.session.execute(select(schema.ChunkGroupChunkBinding).where(combined_condition)).scalars().all():
				result[ChunkGroupChunkBindingIdentifier(binding.chunk_group_id, binding.chunk_offset)] = binding
		return result

	def get_chunk_group_chunk_bindings(self, identifiers: List[ChunkGroupChunkBindingIdentifier]) -> Dict[ChunkGroupChunkBindingIdentifier, schema.ChunkGroupChunkBinding]:
		result: Dict[ChunkGroupChunkBindingIdentifier, schema.ChunkGroupChunkBinding] = {}
		for id_, binding in self.get_chunk_group_chunk_bindings_opt(identifiers).items():
			if binding is None:
				raise ChunkGroupChunkBindingNotFound(id_.chunk_group_id, id_.chunk_offset)
			result[id_] = binding
		return result

	def get_chunk_group_chunk_binding_count(self) -> int:
		return _int_or_0(self.session.execute(select(func.count()).select_from(schema.ChunkGroupChunkBinding)).scalar_one())

	def get_chunk_group_chunk_binding_for_chunk_group(self, chunk_group_id: int) -> List[schema.ChunkGroupChunkBinding]:
		return _list_it(self.session.execute(
			select(schema.ChunkGroupChunkBinding).
			where(schema.ChunkGroupChunkBinding.chunk_group_id == chunk_group_id)
		).scalars().all())

	def get_chunk_group_chunk_bindings_for_chunk_groups(self, chunk_group_ids: List[int]) -> List[schema.ChunkGroupChunkBinding]:
		result: List[schema.ChunkGroupChunkBinding] = []
		for view in collection_utils.slicing_iterate(chunk_group_ids, self.__safe_var_limit):
			result.extend(self.session.execute(
				select(schema.ChunkGroupChunkBinding).
				where(schema.ChunkGroupChunkBinding.chunk_group_id.in_(view))
			).scalars().all())
		return result

	def get_chunk_group_ids_by_chunk_ids(self, chunk_ids: List[int]) -> List[int]:
		chunk_group_ids: Set[int] = set()
		for v_chunk_ids in collection_utils.slicing_iterate(chunk_ids, self.__safe_var_limit):
			chunk_group_ids.update(
				self.session.execute(
					select(schema.ChunkGroupChunkBinding.chunk_group_id).
					where(schema.ChunkGroupChunkBinding.chunk_id.in_(v_chunk_ids)).
					distinct()
				).scalars().all()
			)
		return list(sorted(chunk_group_ids))

	def list_chunk_group_chunk_bindings(self, limit: Optional[int] = None, offset: Optional[int] = None) -> List[schema.ChunkGroupChunkBinding]:
		s = select(schema.ChunkGroupChunkBinding)
		if limit is not None:
			s = s.limit(limit)
		if offset is not None:
			s = s.offset(offset)
		return _list_it(self.session.execute(s).scalars().all())

	def iterate_chunk_group_chunk_binding_batch(self, *, batch_size: int) -> Iterator[List[schema.ChunkGroupChunkBinding]]:
		limit, offset = batch_size, 0
		while True:
			bindings = self.list_chunk_group_chunk_bindings(limit=limit, offset=offset)
			if len(bindings) == 0:
				break
			yield bindings
			offset += limit

	def get_chunk_group_chunks(self, chunk_group_id: int) -> List[OffsetChunk]:
		"""
		result is sorted
		"""
		stmt = (
			select(schema.ChunkGroupChunkBinding.chunk_offset, schema.Chunk).
			join(schema.Chunk, schema.ChunkGroupChunkBinding.chunk_id == schema.Chunk.id).
			where(schema.ChunkGroupChunkBinding.chunk_group_id == chunk_group_id)
		)
		result: Sequence[Row[Tuple[int, schema.Chunk]]] = self.session.execute(stmt).all()
		return sorted(OffsetChunk(offset, chunk) for offset, chunk in result)

	def get_chunk_group_chunks_batch(self, chunk_group_ids: List[int]) -> Dict[int, List[OffsetChunk]]:
		"""
		return chunk_group_id -> list of chunks in this chunk group. all given chunk_group_ids are in the dict
		"""
		result: Dict[int, List[OffsetChunk]] = {cg_id: [] for cg_id in chunk_group_ids}
		for view in collection_utils.slicing_iterate(chunk_group_ids, self.__safe_var_limit):
			stmt = (
				select(schema.ChunkGroupChunkBinding.chunk_group_id, schema.ChunkGroupChunkBinding.chunk_offset, schema.Chunk).
				join(schema.Chunk, schema.ChunkGroupChunkBinding.chunk_id == schema.Chunk.id).
				where(schema.ChunkGroupChunkBinding.chunk_group_id.in_(view))
			)
			rows: Sequence[Row[Tuple[int, int, schema.Chunk]]] = self.session.execute(stmt).all()
			for chunk_group_id, offset, chunk in rows:
				result[chunk_group_id].append(OffsetChunk(offset, chunk))
		for cg_id in result:
			result[cg_id].sort()
		return result

	def list_orphan_chunk_group_chunk_bindings(self, limit: Optional[int] = None, offset: Optional[int] = None) -> List[schema.ChunkGroupChunkBinding]:
		"""
		Find all ChunkGroupChunkBinding, whose chunk_group_id points to a non-existent ChunkGroup
		"""
		stmt = (
			select(schema.ChunkGroupChunkBinding).
			outerjoin(schema.ChunkGroup, schema.ChunkGroupChunkBinding.chunk_group_id == schema.ChunkGroup.id).
			where(schema.ChunkGroup.id.is_(None))
		)
		if limit is not None:
			stmt = stmt.limit(limit)
		if offset is not None:
			stmt = stmt.offset(offset)
		return _list_it(self.session.execute(stmt).scalars().all())

	def delete_chunk_group_chunk_bindings_for_chunk_groups(self, chunk_group_ids: List[int]):
		for view in collection_utils.slicing_iterate(chunk_group_ids, self.__safe_var_limit):
			self.session.execute(
				delete(schema.ChunkGroupChunkBinding).
				where(schema.ChunkGroupChunkBinding.chunk_group_id.in_(view))
			)

	def delete_all_chunk_group_chunk_bindings(self):
		self.session.execute(delete(schema.ChunkGroupChunkBinding))

	def delete_chunk_group_chunk_binding(self, binding: schema.ChunkGroupChunkBinding):
		self.session.delete(binding)

	def delete_chunk_group_chunk_bindings(self, identifiers: List[ChunkGroupChunkBindingIdentifier]):
		for view in collection_utils.slicing_iterate(identifiers, self.__safe_var_limit // 2):
			conditions = []
			for identifier in view:
				conditions.append(and_(
					schema.ChunkGroupChunkBinding.chunk_group_id == identifier.chunk_group_id,
					schema.ChunkGroupChunkBinding.chunk_offset == identifier.chunk_offset
				))
			combined_condition = or_(*conditions)
			self.session.execute(delete(schema.ChunkGroupChunkBinding).where(combined_condition))

	# ===================================== BlobChunkGroupBinding =====================================

	class CreateBlobChunkGroupBindingKwargs(TypedDict):
		blob_id: int
		chunk_group_offset: int
		chunk_group_id: int

	@classmethod
	def create_blob_chunk_group_binding(cls, **kwargs: Unpack[CreateBlobChunkGroupBindingKwargs]) -> schema.BlobChunkGroupBinding:
		bcg = schema.BlobChunkGroupBinding(**kwargs)
		# cls.__validate_int_fields_range(bcg)
		return bcg

	def create_and_add_blob_chunk_group_binding(self, **kwargs: Unpack[CreateBlobChunkGroupBindingKwargs]) -> schema.BlobChunkGroupBinding:
		bcg = self.create_blob_chunk_group_binding(**kwargs)
		self.add(bcg)
		return bcg

	def get_blob_chunk_group_bindings_opt(self, identifiers: List[BlobChunkGroupBindingIdentifier]) -> Dict[BlobChunkGroupBindingIdentifier, Optional[schema.BlobChunkGroupBinding]]:
		"""
		All given identifiers are in the dict
		"""
		result: Dict[BlobChunkGroupBindingIdentifier, Optional[schema.BlobChunkGroupBinding]] = {id_: None for id_ in identifiers}
		for view in collection_utils.slicing_iterate(identifiers, self.__safe_var_limit // 2):
			conditions = []
			for identifier in view:
				conditions.append(and_(
					schema.BlobChunkGroupBinding.blob_id == identifier.blob_id,
					schema.BlobChunkGroupBinding.chunk_group_offset == identifier.chunk_group_offset
				))
			combined_condition = or_(*conditions)
			for binding in self.session.execute(select(schema.BlobChunkGroupBinding).where(combined_condition)).scalars().all():
				result[BlobChunkGroupBindingIdentifier(binding.blob_id, binding.chunk_group_offset)] = binding
		return result

	def get_blob_chunk_group_bindings(self, identifiers: List[BlobChunkGroupBindingIdentifier]) -> Dict[BlobChunkGroupBindingIdentifier, schema.BlobChunkGroupBinding]:
		result: Dict[BlobChunkGroupBindingIdentifier, schema.BlobChunkGroupBinding] = {}
		for id_, binding in self.get_blob_chunk_group_bindings_opt(identifiers).items():
			if binding is None:
				raise BlobChunkGroupBindingNotFound(id_.blob_id, id_.chunk_group_offset)
			result[id_] = binding
		return result

	def get_blob_chunk_group_binding_count(self) -> int:
		return _int_or_0(self.session.execute(select(func.count()).select_from(schema.BlobChunkGroupBinding)).scalar_one())

	def get_chunked_blob_chunk_count(self) -> int:
		"""
		Sum of chunk_count over all BlobChunkGroupBinding rows
		i.e. total chunk references from all chunked blobs, counting shared chunk groups once per blob
		"""
		return _int_or_0(self.session.execute(
			select(func.sum(schema.ChunkGroup.chunk_count)).
			join(schema.BlobChunkGroupBinding, schema.BlobChunkGroupBinding.chunk_group_id == schema.ChunkGroup.id)
		).scalar_one())

	def get_blob_chunk_group_bindings_for_blob(self, blob_id: int) -> List[schema.BlobChunkGroupBinding]:
		return _list_it(self.session.execute(
			select(schema.BlobChunkGroupBinding).
			where(schema.BlobChunkGroupBinding.blob_id == blob_id)
		).scalars().all())

	def get_blob_chunk_group_bindings_for_blobs(self, blob_ids: List[int]) -> List[schema.BlobChunkGroupBinding]:
		result: List[schema.BlobChunkGroupBinding] = []
		for view in collection_utils.slicing_iterate(blob_ids, self.__safe_var_limit):
			result.extend(self.session.execute(
				select(schema.BlobChunkGroupBinding).
				where(schema.BlobChunkGroupBinding.blob_id.in_(view))
			).scalars().all())
		return result

	def get_blobs_by_chunk_group_ids(self, chunk_group_ids: List[int]) -> List[schema.Blob]:
		blob_by_ids: Dict[int, schema.Blob] = {}
		for v_chunk_group_ids in collection_utils.slicing_iterate(chunk_group_ids, self.__safe_var_limit):
			blob: schema.Blob
			for blob in self.session.execute(
	            select(schema.Blob).
	            join(schema.BlobChunkGroupBinding, schema.Blob.id == schema.BlobChunkGroupBinding.blob_id).
	            where(schema.BlobChunkGroupBinding.chunk_group_id.in_(v_chunk_group_ids)).
	            distinct()
			).scalars().all():
				blob_by_ids[blob.id] = blob
		return list(blob_by_ids.values())

	def list_blob_chunk_group_bindings(self, limit: Optional[int] = None, offset: Optional[int] = None) -> List[schema.BlobChunkGroupBinding]:
		s = select(schema.BlobChunkGroupBinding)
		if limit is not None:
			s = s.limit(limit)
		if offset is not None:
			s = s.offset(offset)
		return _list_it(self.session.execute(s).scalars().all())

	def iterate_blob_chunk_group_binding_batch(self, *, batch_size: int) -> Iterator[List[schema.BlobChunkGroupBinding]]:
		limit, offset = batch_size, 0
		while True:
			bindings = self.list_blob_chunk_group_bindings(limit=limit, offset=offset)
			if len(bindings) == 0:
				break
			yield bindings
			offset += limit

	def get_blob_chunk_group_count(self, blob_id: int) -> int:
		return _int_or_0(self.session.execute(
			select(func.count()).
			select_from(schema.BlobChunkGroupBinding).
			where(schema.BlobChunkGroupBinding.blob_id == blob_id)
		).scalar_one())

	def get_blob_chunk_groups(self, blob_id: int) -> List[OffsetChunkGroup]:
		"""
		result is sorted
		"""
		stmt = (
			select(schema.BlobChunkGroupBinding.chunk_group_offset, schema.ChunkGroup).
			join(schema.ChunkGroup, schema.BlobChunkGroupBinding.chunk_group_id == schema.ChunkGroup.id).
			where(schema.BlobChunkGroupBinding.blob_id == blob_id)
		)
		result: Sequence[Row[Tuple[int, schema.ChunkGroup]]] = self.session.execute(stmt).all()
		return sorted(OffsetChunkGroup(offset, chunk_group) for offset, chunk_group in result)

	def get_blob_chunk_count(self, blob_id: int) -> int:
		return _int_or_0(self.session.execute(
			select(func.count()).
			select_from(schema.BlobChunkGroupBinding).
			join(
				schema.ChunkGroupChunkBinding,
				schema.BlobChunkGroupBinding.chunk_group_id == schema.ChunkGroupChunkBinding.chunk_group_id
			).
			where(schema.BlobChunkGroupBinding.blob_id == blob_id)
		).scalar_one())

	def get_blob_chunks(self, blob_id: int, *, limit: Optional[int] = None) -> List['OffsetChunkRow']:
		"""
		result is sorted
		"""
		absolute_offset = (schema.BlobChunkGroupBinding.chunk_group_offset + schema.ChunkGroupChunkBinding.chunk_offset).label('absolute_offset')
		stmt = (
			select(
				absolute_offset,
				schema.Chunk.id,
				schema.Chunk.hash,
				schema.Chunk.compress,
				schema.Chunk.raw_size,
				schema.Chunk.stored_size,
				schema.Chunk.pack_id,
				schema.Chunk.pack_offset,
			).
			select_from(schema.BlobChunkGroupBinding).
			join(
				schema.ChunkGroupChunkBinding,
				schema.BlobChunkGroupBinding.chunk_group_id == schema.ChunkGroupChunkBinding.chunk_group_id
			).
			join(
				schema.Chunk,
				schema.ChunkGroupChunkBinding.chunk_id == schema.Chunk.id
			).
			where(schema.BlobChunkGroupBinding.blob_id == blob_id).
			order_by(absolute_offset)
		)
		if limit is not None:
			stmt = stmt.limit(limit)
		result: Sequence[Row[Tuple[int, int, str, str, int, int, int, int]]] = self.session.execute(stmt).all()

		from prime_backup.db.rows import ChunkRow, OffsetChunkRow
		return [
			OffsetChunkRow(
				offset=offset,
				chunk=ChunkRow(
					id=chunk_id,
					hash=chunk_hash,
					compress=compress,
					raw_size=raw_size,
					stored_size=stored_size,
					pack_id=pack_id,
					pack_offset=pack_offset,
				),
			)
			for offset, chunk_id, chunk_hash, compress, raw_size, stored_size, pack_id, pack_offset in result
		]

	def batch_get_blob_pretty_chunks(self, blob_ids: List[int]) -> Dict[int, List['PrettyChunk']]:
		"""
		The result contains all given blob ids. Chunk lists are sorted.
		"""
		from prime_backup.types.chunker import PrettyChunk

		blob_ids = collection_utils.deduplicated_list(blob_ids)
		result: Dict[int, List['PrettyChunk']] = {blob_id: [] for blob_id in blob_ids}
		if len(blob_ids) == 0:
			return result

		absolute_offset = (schema.BlobChunkGroupBinding.chunk_group_offset + schema.ChunkGroupChunkBinding.chunk_offset).label('absolute_offset')
		for view in collection_utils.slicing_iterate(blob_ids, self.__safe_var_limit):
			stmt = (
				select(
					schema.BlobChunkGroupBinding.blob_id,
					absolute_offset,
					schema.Chunk.raw_size,
					schema.Chunk.hash,
				).
				select_from(schema.BlobChunkGroupBinding).
				join(
					schema.ChunkGroupChunkBinding,
					schema.BlobChunkGroupBinding.chunk_group_id == schema.ChunkGroupChunkBinding.chunk_group_id
				).
				join(
					schema.Chunk,
					schema.ChunkGroupChunkBinding.chunk_id == schema.Chunk.id
				).
				where(schema.BlobChunkGroupBinding.blob_id.in_(view)).
				order_by(schema.BlobChunkGroupBinding.blob_id, absolute_offset)
			)
			rows: Sequence[Row[Tuple[int, int, int, str]]] = self.session.execute(stmt).all()
			for blob_id, offset, raw_size, chunk_hash in rows:
				result[blob_id].append(PrettyChunk(offset, raw_size, chunk_hash))
		return result

	@dataclasses.dataclass(frozen=True)
	class ListBlobChunkGroupBindingsItem:
		binding: schema.BlobChunkGroupBinding
		blob: Optional[schema.Blob]

	def list_orphan_blob_chunk_group_bindings(self, limit: Optional[int] = None, offset: Optional[int] = None) -> List[ListBlobChunkGroupBindingsItem]:
		"""
		Find all BlobChunkGroupBinding, whose blob_id points to (any of the following):
		1. A non-existent Blob
		2. A Blob whose storage_method is not `BlobStorageMethod.chunked`
		"""
		stmt = (
			select(schema.BlobChunkGroupBinding, schema.Blob).
			outerjoin(schema.Blob, schema.BlobChunkGroupBinding.blob_id == schema.Blob.id).
			where(
				or_(
					schema.Blob.id.is_(None),
					schema.Blob.storage_method != BlobStorageMethod.chunked.value,
				)
			)
		)
		if limit is not None:
			stmt = stmt.limit(limit)
		if offset is not None:
			stmt = stmt.offset(offset)

		blob: Optional[schema.Blob]
		rows: Sequence[Row[Tuple[schema.BlobChunkGroupBinding, schema.Blob]]] = self.session.execute(stmt).all()
		result: List[DbSession.ListBlobChunkGroupBindingsItem] = []
		for binding, blob in rows:
			result.append(self.ListBlobChunkGroupBindingsItem(binding, blob if (blob is not None and blob.id is not None) else None))
		return result

	def delete_blob_chunk_group_bindings_for_blobs(self, blob_ids: List[int]):
		for view in collection_utils.slicing_iterate(blob_ids, self.__safe_var_limit):
			self.session.execute(
				delete(schema.BlobChunkGroupBinding).
				where(schema.BlobChunkGroupBinding.blob_id.in_(view))
			)

	def delete_all_blob_chunk_group_bindings(self):
		self.session.execute(delete(schema.BlobChunkGroupBinding))

	def delete_blob_chunk_group_binding(self, binding: schema.BlobChunkGroupBinding):
		self.session.delete(binding)

	def delete_blob_chunk_group_bindings(self, identifiers: List[BlobChunkGroupBindingIdentifier]):
		for view in collection_utils.slicing_iterate(identifiers, self.__safe_var_limit // 2):
			conditions = []
			for identifier in view:
				conditions.append(and_(
					schema.BlobChunkGroupBinding.blob_id == identifier.blob_id,
					schema.BlobChunkGroupBinding.chunk_group_offset == identifier.chunk_group_offset
				))
			combined_condition = or_(*conditions)
			self.session.execute(delete(schema.BlobChunkGroupBinding).where(combined_condition))

	# ===================================== File =====================================

	class CreateFileKwargs(TypedDict):
		fileset_id: NotRequired[int]
		path: str
		role: int
		mode: int
		content: Optional[bytes]
		blob_id: NotRequired[Optional[int]]
		blob_storage_method: NotRequired[Optional[int]]
		blob_hash: NotRequired[Optional[str]]
		blob_compress: NotRequired[Optional[str]]
		blob_raw_size: NotRequired[Optional[int]]
		blob_stored_size: NotRequired[Optional[int]]
		uid: Optional[int]
		gid: Optional[int]
		mtime: Optional[int]
		mtime_ns_part: Optional[int]

	@classmethod
	def create_file(cls, *, blob: Optional[schema.Blob] = None, **kwargs: Unpack[CreateFileKwargs]) -> schema.File:
		if blob is not None:
			kwargs['blob_id'] = blob.id
			kwargs['blob_storage_method'] = blob.storage_method
			kwargs['blob_hash'] = blob.hash
			kwargs['blob_compress'] = blob.compress
			kwargs['blob_raw_size'] = blob.raw_size
			kwargs['blob_stored_size'] = blob.stored_size
		file = schema.File(**kwargs)
		cls.__validate_int_fields_range(file)
		return file

	@classmethod
	def create_delta_remove_file(cls, *, path: str, fileset_id: Optional[int] = None) -> schema.File:
		return cls.create_file(
			**(dict(fileset_id=fileset_id) if fileset_id is not None else {}),  # type: ignore
			path=path,
			role=FileRole.delta_remove.value,
			mode=0,
			content=None,
			uid=None,
			gid=None,
			mtime=None,
			mtime_ns_part=None,
		)

	def get_file_in_fileset_opt(self, fileset_id: int, path: str) -> Optional[schema.File]:
		return self.session.get(schema.File, dict(fileset_id=fileset_id, path=path))

	def get_file_in_fileset(self, fileset_id: int, path: str) -> schema.File:
		file = self.get_file_in_fileset_opt(fileset_id, path)
		if file is None:
			raise FilesetFileNotFound(fileset_id, path)
		return file

	def get_file_in_backup_opt(self, backup_or_backup_id: Union[int, schema.Backup], path: str) -> Optional[schema.File]:
		backup = self.__convert_backup_or_backup_id_to_backup(backup_or_backup_id)

		file_delta = self.get_file_in_fileset_opt(backup.fileset_id_delta, path)
		if file_delta is not None:
			if file_delta.role not in [FileRole.delta_add.value, FileRole.delta_override.value]:
				return None
			return file_delta

		return self.get_file_in_fileset_opt(backup.fileset_id_base, path)

	def get_file_in_backup(self, backup_or_backup_id: Union[int, schema.Backup], path: str) -> schema.File:
		backup = self.__convert_backup_or_backup_id_to_backup(backup_or_backup_id)
		file = self.get_file_in_backup_opt(backup, path)
		if file is None:
			raise BackupFileNotFound(backup.id, path)
		return file

	def get_file_objects_opt(self, file_identifiers: List[FileIdentifier]) -> Dict[FileIdentifier, Optional[schema.File]]:
		"""
		All given identifiers are in the dict
		"""
		result: Dict[FileIdentifier, Optional[schema.File]] = {fid: None for fid in file_identifiers}
		for view in collection_utils.slicing_iterate(file_identifiers, self.__safe_var_limit // 2):
			conditions = []
			for identifier in view:
				conditions.append(and_(
					schema.File.fileset_id == identifier.fileset_id,
					schema.File.path == identifier.path
				))
			combined_condition = or_(*conditions)
			for file in self.session.execute(select(schema.File).where(combined_condition)).scalars().all():
				result[FileIdentifier(file.fileset_id, file.path)] = file
		return result

	def get_file_objects(self, file_identifiers: List[FileIdentifier]) -> Dict[FileIdentifier, schema.File]:
		"""
		All given identifiers are in the dict
		:raise FilesetFileNotFound
		"""
		result: Dict[FileIdentifier, schema.File] = {}
		for file_identifier, file in self.get_file_objects_opt(file_identifiers).items():
			if file is None:
				raise FilesetFileNotFound(file_identifier.fileset_id, file_identifier.path)
			result[file_identifier] = file
		return result

	def get_file_object_count(self) -> int:
		return _int_or_0(self.session.execute(select(func.count()).select_from(schema.File)).scalar_one())

	def get_file_object_count_with_blob(self) -> int:
		return _int_or_0(self.session.execute(select(func.count(schema.File.blob_id))).scalar_one())

	def get_file_total_count(self) -> int:
		total_count = 0
		for col in [schema.Backup.fileset_id_base, schema.Backup.fileset_id_delta]:
			total_count += _int_or_0(self.session.execute(
			    func.sum(schema.Fileset.file_count).select().
			    join(schema.Backup, schema.Fileset.id == col)
			).scalar_one())
		return total_count

	def get_file_total_raw_size_sum(self) -> int:
		raw_size_sum = 0
		for col in [schema.Backup.fileset_id_base, schema.Backup.fileset_id_delta]:
			raw_size_sum += _int_or_0(self.session.execute(
			    func.sum(schema.Fileset.file_raw_size_sum).select().
			    join(schema.Backup, schema.Fileset.id == col)
			).scalar_one())
		return raw_size_sum

	def get_file_by_blob_hashes(self, hashes: List[str], *, limit: Optional[int] = None) -> List[schema.File]:
		hashes = collection_utils.deduplicated_list(hashes)
		result: List[schema.File] = []
		for view in collection_utils.slicing_iterate(hashes, self.__safe_var_limit):
			st = select(schema.File).where(schema.File.blob_hash.in_(view))
			if limit is not None:
				st = st.limit(max(0, limit - len(result)))
			result.extend(self.session.execute(st).scalars().all())
			if limit is not None and len(result) >= limit:
				break
		return result

	def get_file_count_by_blob_hashes(self, hashes: List[str]) -> int:
		cnt = 0
		for view in collection_utils.slicing_iterate(hashes, self.__safe_var_limit):
			cnt += _int_or_0(self.session.execute(
				select(func.count()).
				select_from(schema.File).
				where(schema.File.blob_hash.in_(view))
			).scalar_one())
		return cnt

	def list_files(self, limit: Optional[int] = None, offset: Optional[int] = None) -> List[schema.File]:
		s = select(schema.File)
		if limit is not None:
			s = s.limit(limit)
		if offset is not None:
			s = s.offset(offset)
		return _list_it(self.session.execute(s).scalars().all())

	def list_directory_files_in_backup(self, backup_or_backup_id: Union[int, schema.Backup], dir_path: str) -> List[schema.File]:
		def list_one_fileset(fileset_id: int) -> List[schema.File]:
			s = select(schema.File).where(schema.File.fileset_id == fileset_id)
			if dir_path == '':
				s = s.where(~schema.File.path.contains('/'))
			else:
				s = s.where(schema.File.path.startswith(dir_path + '/'))
				s = s.where(not_(schema.File.path.like(dir_path + '/%/%')))
			return _list_it(self.session.execute(s).scalars().all())

		backup = self.__convert_backup_or_backup_id_to_backup(backup_or_backup_id)
		files_base = list_one_fileset(backup.fileset_id_base)
		files_delta = list_one_fileset(backup.fileset_id_delta)
		return self.merge_fileset_files(files_base, files_delta)

	def list_directory_tree_files_in_backup(self, backup_or_backup_id: Union[int, schema.Backup], dir_path: str) -> List[schema.File]:
		if dir_path == '':
			return self.get_backup_files(backup_or_backup_id)

		def list_one_fileset(fileset_id: int) -> List[schema.File]:
			s = select(schema.File).where(schema.File.fileset_id == fileset_id)
			s = s.where(or_(schema.File.path == dir_path, func.instr(schema.File.path, dir_path + '/') == 1))
			return _list_it(self.session.execute(s).scalars().all())

		backup = self.__convert_backup_or_backup_id_to_backup(backup_or_backup_id)
		files_base = list_one_fileset(backup.fileset_id_base)
		files_delta = list_one_fileset(backup.fileset_id_delta)
		return self.merge_fileset_files(files_base, files_delta)

	def iterate_file_batch(self, *, batch_size: int = 5000) -> Iterator[List[schema.File]]:
		limit, offset = batch_size, 0
		while True:
			files = self.list_files(limit=limit, offset=offset)
			if len(files) == 0:
				break
			yield files
			offset += limit

	def delete_file(self, file: schema.File):
		self.session.delete(file)

	def has_file_with_hash(self, h: str):
		q = self.session.query(schema.File).filter_by(blob_hash=h).exists()
		return bool(self.session.query(q).scalar())

	def calc_file_stored_size_sum(self, fileset_id: int) -> int:
		return _int_or_0(self.session.execute(
			select(func.sum(schema.File.blob_stored_size)).
			where(schema.File.fileset_id == fileset_id)
		).scalar_one())

	def calc_overridden_or_removed_base_file_stored_size_sum(self, delta: schema.Fileset) -> int:
		replaced_paths = select(schema.File.path).where(
			schema.File.fileset_id == delta.id,
			schema.File.role.in_((FileRole.delta_override.value, FileRole.delta_remove.value)),
		)
		return _int_or_0(self.session.execute(
			select(func.sum(schema.File.blob_stored_size)).where(
				schema.File.fileset_id == delta.base_id,
				schema.File.path.in_(replaced_paths),
			)
		).scalar_one())

	# ==================================== Fileset ====================================

	class CreateFilesetKwargs(TypedDict):
		base_id: int
		file_object_count: int
		file_count: int
		file_raw_size_sum: int
		file_stored_size_sum: int

	def create_and_add_fileset(self, **kwargs: Unpack[CreateFilesetKwargs]) -> schema.Fileset:
		fileset = schema.Fileset(**kwargs)
		# self.__validate_int_fields_range(fileset)
		self.add(fileset)
		return fileset

	def get_fileset_count(self) -> int:
		return _int_or_0(self.session.execute(select(func.count()).select_from(schema.Fileset)).scalar_one())

	def get_fileset_opt(self, fileset_id: int) -> Optional[schema.Fileset]:
		return self.session.get(schema.Fileset, fileset_id)

	def get_fileset(self, fileset_id: int) -> schema.Fileset:
		fileset = self.get_fileset_opt(fileset_id)
		if fileset is None:
			raise FilesetNotFound(fileset_id)
		return fileset

	def get_filesets_opt(self, fileset_ids: List[int]) -> Dict[int, Optional[schema.Fileset]]:
		"""
		:return: a dict, fileset id -> optional Fileset. All given ids are in the dict
		"""
		result: Dict[int, Optional[schema.Fileset]] = {fsid: None for fsid in fileset_ids}
		for view in collection_utils.slicing_iterate(fileset_ids, self.__safe_var_limit):
			fileset: schema.Fileset
			for fileset in self.session.execute(select(schema.Fileset).where(schema.Fileset.id.in_(view))).scalars().all():
				result[fileset.id] = fileset
		return result

	def get_filesets(self, fileset_ids: List[int]) -> Dict[int, schema.Fileset]:
		"""
		:return: a dict, fileset id -> Fileset. All given ids are in the dict
		"""
		result: Dict[int, schema.Fileset] = {}
		for fileset_id, fileset_opt in self.get_filesets_opt(fileset_ids).items():
			if fileset_opt is None:
				raise FilesetNotFound(fileset_id)
			result[fileset_id] = fileset_opt
		return result

	def check_filesets_existence(self, fileset_ids: List[int]) -> Dict[int, bool]:
		result: Dict[int, bool] = {fsid: False for fsid in fileset_ids}
		for view in collection_utils.slicing_iterate(fileset_ids, self.__safe_var_limit):
			for fsid in self.session.execute(select(schema.Fileset.id).where(schema.Fileset.id.in_(view))).scalars().all():
				result[fsid] = True
		return result

	def get_fileset_associated_backup_count(self, fileset_id: int) -> int:
		return _int_or_0(self.session.execute(
			select(func.count()).
			select_from(schema.Backup).
			where(or_(
				schema.Backup.fileset_id_base == fileset_id,
				schema.Backup.fileset_id_delta == fileset_id,
			))
		).scalar_one())

	def get_fileset_associated_backup_ids(self, fileset_id: int, limit: Optional[int]) -> List[int]:
		if limit is not None and limit <= 0:
			return []
		return _list_it(self.session.execute(
			select(schema.Backup.id).
			where(or_(
				schema.Backup.fileset_id_base == fileset_id,
				schema.Backup.fileset_id_delta == fileset_id,
			)).
			order_by(desc(schema.Backup.id)).
			limit(limit)
		).scalars().all())

	def get_fileset_delta_file_object_count_sum(self, base_fileset_id: int) -> int:
		"""For those backups whose base fileset is the given one, sum up the file_object_count of their delta filesets"""
		delta_fileset_ids = self.session.execute(
			select(schema.Backup.fileset_id_delta).
			where(schema.Backup.fileset_id_base == base_fileset_id).
			distinct()
		).scalars().all()

		count_sum = 0
		for view in collection_utils.slicing_iterate(_list_it(delta_fileset_ids), self.__safe_var_limit):
			count_sum += _int_or_0(self.session.execute(
				select(func.sum(schema.Fileset.file_object_count)).
				select_from(schema.Fileset).
				where(schema.Fileset.id.in_(view))
			).scalar_one())
		return count_sum

	def get_last_n_base_fileset(self, limit: int) -> List[schema.Fileset]:
		return _list_it(self.session.execute(
			select(schema.Fileset).
			where(schema.Fileset.base_id == 0).
			order_by(desc(schema.Fileset.id)).
			limit(limit)
		).scalars().all())
	
	def get_fileset_files(self, fileset_id: Optional[int]) -> List[schema.File]:
		if fileset_id is None:
			return []
		return _list_it(self.session.execute(
			select(schema.File).
			where(schema.File.fileset_id == fileset_id)
		).scalars().all())

	def get_fileset_file_paths(self, fileset_id: int) -> List[str]:
		return _list_it(self.session.execute(
			select(schema.File.path).
			where(schema.File.fileset_id == fileset_id)
		).scalars().all())

	def get_fileset_file_path_and_role(self, fileset_id: int) -> Dict[str, int]:
		return {
			row.path: row.role
			for row in self.session.execute(
				select(schema.File.path, schema.File.role).
				where(schema.File.fileset_id == fileset_id)
			)
		}

	def get_fileset_ids_by_blob_hashes(self, hashes: List[str]) -> List[int]:
		fileset_ids: Set[int] = set()
		for v_hashes in collection_utils.slicing_iterate(hashes, self.__safe_var_limit):
			fileset_ids.update(
				self.session.execute(
					select(schema.File.fileset_id).
					where(schema.File.blob_hash.in_(v_hashes)).
					distinct()
				).scalars().all()
			)
		return list(sorted(fileset_ids))

	def get_delta_filesets_for_base_fileset(self, base_fileset_id: int) -> List[schema.Fileset]:
		return _list_it(self.session.execute(
			select(schema.Fileset).
			where(schema.Fileset.base_id == base_fileset_id)
		).scalars().all())

	def delete_fileset(self, fileset: schema.Fileset):
		self.session.delete(fileset)

	def list_filesets(self, is_base: Optional[bool] = None, limit: Optional[int] = None, offset: Optional[int] = None) -> List[schema.Fileset]:
		s = select(schema.Fileset)
		if is_base is not None:
			if is_base:
				s = s.where(schema.Fileset.base_id == 0)
			else:
				s = s.where(schema.Fileset.base_id != 0)
		if limit is not None:
			s = s.limit(limit)
		if offset is not None:
			s = s.offset(offset)
		return _list_it(self.session.execute(s).scalars().all())

	def list_fileset_ids(self, limit: Optional[int] = None, offset: Optional[int] = None) -> List[int]:
		s = select(schema.Fileset.id)
		if limit is not None:
			s = s.limit(limit)
		if offset is not None:
			s = s.offset(offset)
		return _list_it(self.session.execute(s).scalars().all())

	def iterate_fileset_batch(self, *, batch_size: int = 1000) -> Iterator[List[schema.Fileset]]:
		limit, offset = batch_size, 0
		while True:
			filesets = self.list_filesets(limit=limit, offset=offset)
			if len(filesets) == 0:
				break
			yield filesets
			offset += limit

	def filtered_orphan_fileset_ids(self, fileset_ids: List[int]) -> List[int]:
		good_fileset_ids: Set[int] = set()
		for view in collection_utils.slicing_iterate(fileset_ids, self.__safe_var_limit):
			for field in [schema.Backup.fileset_id_base, schema.Backup.fileset_id_delta]:
				good_fileset_ids.update(
					self.session.execute(
						select(field).where(field.in_(view)).distinct()
					).scalars().all()
				)
		return [
			fileset_id for fileset_id in fileset_ids
			if fileset_id not in good_fileset_ids
		]

	# ==================================== Backup ====================================

	@classmethod
	def __needs_manual_backup_tag_filter(cls, backup_filter: Optional[BackupFilter]) -> bool:
		"""
		SQLite does not support json query, and the backup filter contains tag filter
		"""
		return backup_filter is not None and len(backup_filter.tag_filters) > 0 and not DbFeatures.supports_json_query()

	@classmethod
	def __manual_backup_tag_filter(cls, backup: schema.Backup, backup_filter: BackupFilter) -> bool:
		tags: BackupTagDict = backup.tags
		for tf in backup_filter.tag_filters:
			def check_one() -> bool:
				if tf.policy == BackupTagFilter.Policy.exists:
					return tf.name.name in tags
				elif tf.policy == BackupTagFilter.Policy.not_exists:
					return tf.name.name not in tags
				elif tf.policy == BackupTagFilter.Policy.equals:
					return tf.name.name in tags and tags[tf.name.name] == tf.value
				elif tf.policy == BackupTagFilter.Policy.not_equals:
					return tf.name.name not in tags or tags[tf.name.name] != tf.value
				elif tf.policy == BackupTagFilter.Policy.exists_and_not_equals:
					return tf.name.name in tags and tags[tf.name.name] != tf.value
				else:
					raise ValueError(tf.policy)
			if not check_one():
				return False
		return True

	@classmethod
	def __sql_backup_tag_filter(cls, s: Select[_TP], backup_filter: BackupFilter) -> Select[_TP]:
		for tf in backup_filter.tag_filters:
			element = schema.Backup.tags[tf.name.name]
			if tf.policy == BackupTagFilter.Policy.exists:
				s = s.filter(element != JSON.NULL)
			elif tf.policy == BackupTagFilter.Policy.not_exists:
				s = s.filter(element == JSON.NULL)
			elif tf.policy in [BackupTagFilter.Policy.equals, BackupTagFilter.Policy.not_equals, BackupTagFilter.Policy.exists_and_not_equals]:
				js_value: Any
				value: Any
				value_type = tf.name.value.type
				if value_type == bool:
					js_value, value = element.as_boolean(), bool(tf.value)
				elif value_type == str:
					js_value, value = element.as_string(), str(tf.value)
				elif value_type == float:
					js_value, value = element.as_float(), float(tf.value)
				elif value_type == int:
					js_value, value = element.as_integer(), int(tf.value)
				else:
					raise TypeError(value_type)

				if tf.policy == BackupTagFilter.Policy.equals:
					filter_ = js_value == value
				elif tf.policy == BackupTagFilter.Policy.not_equals:
					filter_ = (js_value != value) | (element == JSON.NULL)
				elif tf.policy == BackupTagFilter.Policy.exists_and_not_equals:
					filter_ = js_value != value
				else:
					raise ValueError(tf.policy)

				s = s.filter(filter_)
			else:
				raise ValueError(tf.policy)
		return s

	@classmethod
	def __apply_backup_filter(cls, s: Select[_TP], backup_filter: BackupFilter) -> Select[_TP]:
		if backup_filter.id_start is not None:
			s = s.where(schema.Backup.id >= backup_filter.id_start)
		if backup_filter.id_end is not None:
			s = s.where(schema.Backup.id <= backup_filter.id_end)
		if backup_filter.creator is not None:
			s = s.filter_by(creator=str(backup_filter.creator))
		if backup_filter.timestamp_ns_start is not None:
			ts_sec = backup_filter.timestamp_ns_start // (10 ** 9)
			ts_ns_part = backup_filter.timestamp_ns_start % (10 ** 9)
			# The "Row Value Comparisons" was introduced in v3.15.0, which is newer than the default sqlite3 version in centos7
			# For best system compatibility, don't use that for simplification
			# https://sqlite.org/rowvalue.html
			s = s.where(or_(
				schema.Backup.timestamp > ts_sec,
				and_(schema.Backup.timestamp == ts_sec, schema.Backup.timestamp_ns_part >= ts_ns_part)
			))
		if backup_filter.timestamp_ns_end is not None:
			ts_sec = backup_filter.timestamp_ns_end // (10 ** 9)
			ts_ns_part = backup_filter.timestamp_ns_end % (10 ** 9)
			s = s.where(or_(
				schema.Backup.timestamp < ts_sec,
				and_(schema.Backup.timestamp == ts_sec, schema.Backup.timestamp_ns_part <= ts_ns_part)
			))
		if DbFeatures.supports_json_query():
			s = cls.__sql_backup_tag_filter(s, backup_filter)

		sort_order = backup_filter.sort_order or BackupSortOrder.time_r
		if sort_order == BackupSortOrder.time:
			s = s.order_by(schema.Backup.timestamp, schema.Backup.timestamp_ns_part, schema.Backup.id)
		elif sort_order == BackupSortOrder.time_r:
			s = s.order_by(desc(schema.Backup.timestamp), desc(schema.Backup.timestamp_ns_part), desc(schema.Backup.id))
		elif sort_order == BackupSortOrder.id:
			s = s.order_by(schema.Backup.id)
		elif sort_order == BackupSortOrder.id_r:
			s = s.order_by(desc(schema.Backup.id))
		else:
			raise ValueError(sort_order)

		return s

	class CreateBackupKwargs(TypedDict):
		timestamp: NotRequired[int]
		timestamp_ns_part: Optional[int]
		creator: str
		comment: str
		targets: List[str]
		tags: BackupTagDict
		fileset_id_base: NotRequired[int]
		fileset_id_delta: NotRequired[int]
		file_count: NotRequired[int]
		file_raw_size_sum: NotRequired[int]
		file_stored_size_sum: NotRequired[int]

	@classmethod
	def create_backup(cls, **kwargs: Unpack[CreateBackupKwargs]) -> schema.Backup:
		"""
		Notes: the backup id is not generated yet. Invoke :meth:`flush` to generate the backup id
		"""
		if kwargs.get('tags', {}).get('pre_restore_backup') is not None:
			from prime_backup import logger
			logger.get().warning('Backup tag "pre_restore_backup" is not used anymore, use tag "temporary" instead')

		backup = schema.Backup(**kwargs)
		# cls.__validate_int_fields_range(backup)
		return backup

	def get_backup_count(self, backup_filter: Optional[BackupFilter] = None) -> int:
		if self.__needs_manual_backup_tag_filter(backup_filter):
			assert backup_filter is not None
			s0 = self.__apply_backup_filter(select(schema.Backup), backup_filter)
			backups = [backup for backup in self.session.execute(s0).scalars().all() if self.__manual_backup_tag_filter(backup, backup_filter)]
			return len(backups)
		else:
			s1 = select(func.count()).select_from(schema.Backup)
			if backup_filter is not None:
				s1 = self.__apply_backup_filter(s1, backup_filter)
			return _int_or_0(self.session.execute(s1).scalar_one())

	def get_backup_opt(self, backup_id: int) -> Optional[schema.Backup]:
		return self.session.get(schema.Backup, backup_id)

	def get_backup(self, backup_id: int) -> schema.Backup:
		backup = self.get_backup_opt(backup_id)
		if backup is None:
			raise BackupNotFound(backup_id)
		return backup

	def __convert_backup_or_backup_id_to_backup(self, backup_or_backup_id: Union[int, schema.Backup]) -> schema.Backup:
		if isinstance(backup_or_backup_id, schema.Backup):
			return backup_or_backup_id
		elif isinstance(backup_or_backup_id, int):
			return self.get_backup(backup_or_backup_id)
		else:
			raise TypeError(type(backup_or_backup_id))

	@classmethod
	def merge_fileset_files(cls, files_base: Iterable[schema.File], files_delta: Iterable[schema.File]) -> List[schema.File]:
		if isinstance(files_delta, list) and len(files_delta) == 0:
			return list(files_base)

		path_to_file = {file.path: file for file in files_base}
		for file in files_delta:
			if file.role in [FileRole.delta_add.value, FileRole.delta_override.value]:
				path_to_file[file.path] = file
			elif file.role == FileRole.delta_remove.value:
				path_to_file.pop(file.path, None)

		return list(path_to_file.values())

	@overload
	def get_backup_files(self, backup_id: int, /) -> List[schema.File]: ...
	@overload
	def get_backup_files(self, backup: schema.Backup, /) -> List[schema.File]: ...

	def get_backup_files(self, backup_or_backup_id: Union[int, schema.Backup], /) -> List[schema.File]:
		backup = self.__convert_backup_or_backup_id_to_backup(backup_or_backup_id)
		files_base = self.get_fileset_files(backup.fileset_id_base)
		files_delta = self.get_fileset_files(backup.fileset_id_delta)
		return self.merge_fileset_files(files_base, files_delta)

	def get_backup_file_paths(self, backup_or_backup_id: Union[int, schema.Backup]) -> List[str]:
		backup = self.__convert_backup_or_backup_id_to_backup(backup_or_backup_id)
		file_paths: Dict[str, None] = dict.fromkeys(self.get_fileset_file_paths(backup.fileset_id_base), None)
		for path, role in self.get_fileset_file_path_and_role(backup.fileset_id_delta).items():
			if role == FileRole.delta_add.value:
				file_paths[path] = None
			elif role == FileRole.delta_remove.value:
				file_paths.pop(path, None)
		return list(file_paths.keys())

	def get_backups_opt(self, backup_ids: List[int]) -> Dict[int, Optional[schema.Backup]]:
		"""
		:return: a dict, backup id -> optional Backup. All given ids are in the dict
		"""
		result: Dict[int, Optional[schema.Backup]] = {bid: None for bid in backup_ids}
		for view in collection_utils.slicing_iterate(backup_ids, self.__safe_var_limit):
			backup: schema.Backup
			for backup in self.session.execute(select(schema.Backup).where(schema.Backup.id.in_(view))).scalars().all():
				result[backup.id] = backup
		return result

	def get_backups(self, backup_ids: List[int]) -> Dict[int, schema.Backup]:
		"""
		:return: a dict, backup id -> Backup. All given ids are in the dict
		"""
		result: Dict[int, schema.Backup] = {}
		for backup_id, backup in self.get_backups_opt(backup_ids).items():
			if backup is None:
				raise BackupNotFound(backup_id)
			result[backup_id] = backup
		return result

	def get_backup_ids_by_fileset_ids(self, fileset_ids: List[int]) -> List[int]:
		backup_ids: Set[int] = set()
		for v_fs_ids in collection_utils.slicing_iterate(fileset_ids, self.__safe_var_limit):
			backup_ids.update(
				self.session.execute(
					select(schema.Backup.id).
					where(or_(
						schema.Backup.fileset_id_base.in_(v_fs_ids),
						schema.Backup.fileset_id_delta.in_(v_fs_ids),
					))
				).scalars().all()
			)
		return list(sorted(backup_ids))

	def get_backup_ids_by_blob_hashes(self, hashes: List[str]) -> List[int]:
		fileset_ids = self.get_fileset_ids_by_blob_hashes(hashes)
		return self.get_backup_ids_by_fileset_ids(fileset_ids)

	def get_last_backup(self) -> Optional[schema.Backup]:
		s = select(schema.Backup).order_by(desc(schema.Backup.id)).limit(1)
		backups = _list_it(self.session.execute(s).scalars().all())
		return backups[0] if backups else None

	class _GetBackupContainingFileHelper:
		def __init__(self, session: Session, file: schema.File):
			self.session = session
			self.file = file
			self.select = self.__create_basic_select()

		def __create_basic_select(self) -> Select:
			if self.file.role in FileRole.standalone_role_ints():
				# in a base fileset
				same_path_delta_file_exists = select(1).where(and_(
					schema.Backup.fileset_id_delta == schema.File.fileset_id,
					schema.File.path == self.file.path,
					schema.File.role.in_(FileRole.delta_role_ints())
				)).correlate(schema.Backup)
				return select(schema.Backup).where(and_(
					schema.Backup.fileset_id_base == self.file.fileset_id,
					not_(exists(same_path_delta_file_exists))
				))
			elif self.file.role in FileRole.delta_role_ints():
				# in a delta fileset
				return select(schema.Backup).where(schema.Backup.fileset_id_delta == self.file.fileset_id)
			else:
				raise AssertionError('unexpected file role {} for a file in a delta fileset {}: {!r}'.format(self.file.role, self.file.fileset_id, self.file))

		def get_backups(self, limit: Optional[int] = None) -> List[schema.Backup]:
			s = self.select.order_by(desc(schema.Backup.id))
			if limit is not None:
				s = s.limit(limit)
			return _list_it(self.session.execute(s).scalars().all())

		def get_count(self) -> int:
			s = select(func.count()).select_from(self.select.subquery())
			return _int_or_0(self.session.execute(s).scalar_one())

	def get_backups_containing_file(self, file: schema.File, *, limit: Optional[int] = None) -> List[schema.Backup]:
		return self._GetBackupContainingFileHelper(self.session, file).get_backups(limit=limit)

	def get_backup_count_containing_file(self, file: schema.File) -> int:
		return self._GetBackupContainingFileHelper(self.session, file).get_count()

	def get_backups_containing_file_with_total(self, file: schema.File, *, limit: Optional[int] = None) -> Tuple[List[schema.Backup], int]:
		helper = self._GetBackupContainingFileHelper(self.session, file)
		return helper.get_backups(limit=limit), helper.get_count()

	def list_backup(self, backup_filter: Optional[BackupFilter] = None, limit: Optional[int] = None, offset: Optional[int] = None) -> List[schema.Backup]:
		s = select(schema.Backup)
		if backup_filter is not None:
			s = self.__apply_backup_filter(s, backup_filter)

		if backup_filter is not None and self.__needs_manual_backup_tag_filter(backup_filter):
			backups = [backup for backup in self.session.execute(s).scalars().all() if self.__manual_backup_tag_filter(backup, backup_filter)]
			if offset is not None:
				backups = backups[offset:]
			if limit is not None:
				backups = backups[:limit]
			return backups
		else:
			if offset is not None:
				s = s.offset(offset)
			if limit is not None:
				s = s.limit(limit)
			return _list_it(self.session.execute(s).scalars().all())

	def iterate_backup_batch(self, *, batch_size: int = 1000) -> Iterator[List[schema.Backup]]:
		limit, offset = batch_size, 0
		while True:
			backups = self.list_backup(limit=limit, offset=offset)
			if len(backups) == 0:
				break
			yield backups
			offset += limit

	def delete_backup(self, backup: schema.Backup):
		self.session.delete(backup)

	def reassign_backup_id(self, order: BackupSortOrder) -> Optional[int]:
		if not DbFeatures.supports_row_number():
			raise RuntimeError('Current SQLite version {} does not support ROW_NUMBER() function'.format(db_utils.get_sqlite_version()))

		order_by: list
		if order == BackupSortOrder.time:
			order_by = [schema.Backup.timestamp, schema.Backup.timestamp_ns_part, schema.Backup.id]
		elif order == BackupSortOrder.time_r:
			order_by = [desc(schema.Backup.timestamp), desc(schema.Backup.timestamp_ns_part), desc(schema.Backup.id)]
		elif order == BackupSortOrder.id:
			order_by = [schema.Backup.id]
		elif order == BackupSortOrder.id_r:
			order_by = [desc(schema.Backup.id)]
		else:
			raise ValueError(order)

		table_name = schema.Backup.__tablename__
		max_id: Optional[int] = self.session.execute(select(func.max(schema.Backup.id))).scalar()
		if max_id is None:
			self.session.execute(
				text(f'''DELETE FROM sqlite_sequence WHERE name = :name''').
				bindparams(name=table_name)
			)
			return None

		# offset backup ids to ensure ids inside [1, backup_count] are unused,
		# to avoid "UNIQUE constraint failed" error on the following new_id updates statement
		self.session.execute(update(schema.Backup).values(id=schema.Backup.id + max_id))
		self.session.flush()

		numbered = select(
			schema.Backup.id,
			func.row_number().over(order_by=order_by).label('new_id')
		).cte('numbered')
		self.session.execute(
			update(schema.Backup).
			values(id=select(numbered.c.new_id).where(numbered.c.id == schema.Backup.id).correlate(schema.Backup).scalar_subquery())
		)

		max_id: int = self.session.execute(select(func.max(schema.Backup.id))).scalar_one()
		self.session.execute(
			text(f'''UPDATE sqlite_sequence SET seq = :seq WHERE name = :name''').
			bindparams(seq=max_id, name=table_name)
		)
		return max_id
