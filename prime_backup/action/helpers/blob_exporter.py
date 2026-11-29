import dataclasses
import functools
import threading
from abc import ABC, abstractmethod
from pathlib import Path
from typing import Optional, Callable, Any, List, Generator

from typing_extensions import override

from prime_backup import logger
from prime_backup.action.helpers.chunk_io import ChunkIO
from prime_backup.action.helpers.pack_reader import PackFileObjectPool
from prime_backup.compressors import CompressMethod
from prime_backup.compressors import Compressor
from prime_backup.db.session import DbSession
from prime_backup.db.values import BlobStorageMethod
from prime_backup.exceptions import VerificationError
from prime_backup.types.blob_info import BlobInfo
from prime_backup.types.chunk_info import OffsetChunkInfo, ChunkInfo
from prime_backup.utils import blob_utils, chunk_utils
from prime_backup.utils import file_utils, hash_utils
from prime_backup.utils.bypass_io import BypassReader
from prime_backup.utils.io_types import SupportsReadBytes


class BlobChunksGetter(ABC):
	@abstractmethod
	def get(self, blob_id: int) -> List[OffsetChunkInfo]:
		...


class ThreadSafeBlobChunksGetter(BlobChunksGetter):
	def __init__(self, session: DbSession):
		self.session = session
		self.lock = threading.Lock()

	@override
	def get(self, blob_id: int) -> List[OffsetChunkInfo]:
		with self.lock:
			return [OffsetChunkInfo.of(oc) for oc in self.session.get_blob_chunks(blob_id)]


class _PeekReader:
	"""
	Exception raised in TarFile.addfile might nuke the whole remaining tar file, which is bad
	We read a few bytes from the stream, to *hopefully* trigger potential decompress exception in advanced,
	make it fail before affecting the actual tar file
	"""
	def __init__(self, file_obj: SupportsReadBytes, peek_size: int):
		self.file_obj = file_obj
		self.peek_size = peek_size
		self.peek_buf: Optional[bytes] = None
		self.peek_buf_idx = 0

	def peek(self):
		if self.peek_buf is not None:
			raise RuntimeError('double peek')
		self.peek_buf = self.file_obj.read(self.peek_size)

	def read(self, n: int = -1) -> bytes:
		if self.peek_buf is None:
			raise RuntimeError('read before peek')

		if self.peek_buf_idx == len(self.peek_buf):
			return self.file_obj.read(n)

		if n == -1:
			data = self.peek_buf[self.peek_buf_idx:] + self.file_obj.read(n)
			self.peek_buf_idx = len(self.peek_buf)
			return data
		else:
			remaining = len(self.peek_buf) - self.peek_buf_idx
			if n <= remaining:
				data = self.peek_buf[self.peek_buf_idx:self.peek_buf_idx + n]
				self.peek_buf_idx += n
				return data
			else:
				data = self.peek_buf[self.peek_buf_idx:] + self.file_obj.read(n - remaining)
				self.peek_buf_idx = len(self.peek_buf)
				return data


class _FailSoftArchiveReader:
	def __init__(self, source: SupportsReadBytes, size: int):
		self.source = source
		self.size = size
		self.remaining = size
		self.error: Optional[Exception] = None

	def read(self, length: int = -1) -> bytes:
		length = self.remaining if length < 0 else min(length, self.remaining)
		parts: List[bytes] = []
		needed = length
		while needed and self.error is None:
			try:
				data = self.source.read(needed)
			except Exception as e:
				self.error = e
				break
			if not data:
				self.error = EOFError(f'blob ended {self.remaining} bytes short of its declared size {self.size}')
				break
			parts.append(data)
			self.remaining -= len(data)
			needed -= len(data)
		if needed:
			parts.append(bytes(needed))
			self.remaining -= needed
		return b''.join(parts)


@dataclasses.dataclass(frozen=True)
class _OpenedChunk:
	offset_chunk: OffsetChunkInfo
	reader: SupportsReadBytes
	verify_callback: Callable[[], None]


class _CombinedChunksReader:
	def __init__(self, chunks_gen: Generator[_OpenedChunk, None, None]):
		self.idx = 0
		self.chunks_gen = chunks_gen
		self.current: Optional[_OpenedChunk] = None
		self.current_read_len = 0
		self.current_verified = False
		self.reach_end = False

	def read(self, length: int = -1) -> bytes:
		if self.reach_end or length == 0:
			return b''
		if self.current is None:
			if not self.__switch_to_next():
				return b''
			assert self.current is not None

		results: List[bytes] = []
		total_read = 0
		while length < 0 or total_read < length:
			if length < 0:
				to_read = -1
			else:
				to_read = length - total_read
			try:
				buf = self.current.reader.read(to_read)
			except Exception as e:
				logger.get().error(f'Failed to read {to_read} bytes from chunk {self.current.offset_chunk}: {e}')
				raise
			total_read += len(buf)
			self.current_read_len += len(buf)
			results.append(buf)
			if self.current_read_len >= self.current.offset_chunk.chunk.raw_size:
				self.__verify_current()
				if not self.__switch_to_next():
					break
			elif to_read == -1 or len(buf) < to_read:
				raise EOFError('chunk {} exhausted after reading {} bytes, expected {}'.format(
					self.current.offset_chunk, self.current_read_len, self.current.offset_chunk.chunk.raw_size,
				))
		return b''.join(results)

	def close(self):
		self.chunks_gen.close()
		self.current = None
		self.reach_end = True

	def __verify_current(self):
		if self.current is not None and not self.current_verified:
			self.current.verify_callback()
			self.current_verified = True

	def __switch_to_next(self) -> bool:
		try:
			self.current = next(self.chunks_gen)
			self.current_read_len = 0
			self.current_verified = False
			return True
		except StopIteration:
			self.reach_end = True
			return False


class BlobExporter:
	def __init__(self, blob_chunks_getter: BlobChunksGetter, blob: BlobInfo, *, file_path: str, verify_blob: bool):
		self.logger = logger.get()
		self.blob_chunks_getter = blob_chunks_getter
		self.file_path = file_path
		self.blob = blob
		self.verify_blob = verify_blob

	def export_to_fs(self, output_path: Path):
		if self.blob.storage_method == BlobStorageMethod.direct:
			self.__export_to_fs_direct(output_path)
		elif self.blob.storage_method == BlobStorageMethod.chunked:
			self.__export_to_fs_chunked(output_path)
		else:
			raise ValueError('unsupported blob storage method {}'.format(self.blob.storage_method))

	def __export_to_fs_direct(self, output_path: Path):
		blob_path = blob_utils.get_blob_path(self.blob.hash)
		compressor = Compressor.create(self.blob.compress)
		if compressor.get_method() == CompressMethod.plain:
			file_utils.copy_file_fast(blob_path, output_path)
			if self.verify_blob:
				sah = hash_utils.calc_file_size_and_hash(output_path)
				self.__verify_exported_blob(sah.size, sah.hash)
		else:
			bypass_reader: Optional[BypassReader] = None
			with compressor.open_decompressed(blob_path) as f_in:
				with open(output_path, 'wb') as f_out:
					if self.verify_blob:
						bypass_reader = BypassReader(f_in, calc_hash=True)
						file_utils.copy_file_obj_fast(bypass_reader, f_out, estimate_read_size=self.blob.raw_size)
					else:
						file_utils.copy_file_obj_fast(f_in, f_out, estimate_read_size=self.blob.raw_size)
			if self.verify_blob and bypass_reader is not None:
				self.__verify_exported_blob(bypass_reader.get_read_len(), bypass_reader.get_hash())

	def __export_to_fs_chunked(self, output_path: Path):
		blob_chunks = self.blob_chunks_getter.get(self.blob.id)
		hash_method = chunk_utils.get_hash_method()

		with open(output_path, 'wb') as f_out, PackFileObjectPool() as pack_file_obj_pool:
			for oc in blob_chunks:
				bypass_reader: Optional[BypassReader] = None
				with ChunkIO(oc.chunk, pack_file_obj_pool=pack_file_obj_pool).open_decompressed() as f_in:
					if self.verify_blob:
						bypass_reader = BypassReader(f_in, calc_hash=True, hash_method=hash_method)
						file_utils.copy_file_obj_fast(bypass_reader, f_out, estimate_read_size=oc.chunk.raw_size)
					else:
						file_utils.copy_file_obj_fast(f_in, f_out, estimate_read_size=oc.chunk.raw_size)

				if self.verify_blob and bypass_reader is not None:
					self.__verify_exported_chunk(oc.chunk, bypass_reader.get_read_len(), bypass_reader.get_hash())

	def export_as_reader(self, reader_csm: Callable[[SupportsReadBytes], Any], *, fail_soft: bool = False):
		def consume(reader: SupportsReadBytes):
			if fail_soft:
				archive_reader = _FailSoftArchiveReader(reader, self.blob.raw_size)
				reader_csm(archive_reader)
				if archive_reader.error is not None:
					raise archive_reader.error
				if reader.read(1):
					raise VerificationError(f'blob exceeds its declared size of {self.blob.raw_size} bytes')
			else:
				reader_csm(reader)

		if self.blob.storage_method == BlobStorageMethod.direct:
			self.__export_as_reader_direct(consume)
		elif self.blob.storage_method == BlobStorageMethod.chunked:
			self.__export_as_reader_chunked(consume)
		else:
			raise ValueError('unsupported blob storage method {}'.format(self.blob.storage_method))

	def __export_as_reader_direct(self, reader_csm: Callable[[SupportsReadBytes], Any]):
		blob_path = blob_utils.get_blob_path(self.blob.hash)

		bypass_reader: Optional[BypassReader] = None
		with Compressor.create(self.blob.compress).open_decompressed(blob_path) as stream:
			try:
				peek_reader = _PeekReader(stream, 32 * 1024)
				peek_reader.peek()
			except Exception as e:
				self.logger.error(f'Failed to peek-read blob file {blob_path!r} for {self.blob}: {e}')
				raise

			if self.verify_blob:
				bypass_reader = BypassReader(peek_reader, calc_hash=True)
				reader_csm(bypass_reader)
			else:
				reader_csm(peek_reader)

		if self.verify_blob and bypass_reader is not None:
			# notes: the read len is always <= info.size
			self.__verify_exported_blob(bypass_reader.get_read_len(), bypass_reader.get_hash())

	def __export_as_reader_chunked(self, reader_csm: Callable[[SupportsReadBytes], Any]):
		blob_chunks = self.blob_chunks_getter.get(self.blob.id)

		def open_chunk_gen() -> Generator[_OpenedChunk, None, None]:
			hash_method = chunk_utils.get_hash_method()
			for oc in blob_chunks:
				with ChunkIO(oc.chunk, pack_file_obj_pool=pack_file_obj_pool).open_decompressed() as f_in:
					try:
						peek_reader = _PeekReader(f_in, 32 * 1024)
						peek_reader.peek()
					except Exception as e:
						self.logger.error(f'Failed to peek-read chunk {oc.chunk.hash} in pack entry {oc.chunk.pack_entry.pack_id}@{oc.chunk.pack_entry.offset} for {oc}: {e}')
						raise

					if self.verify_blob:
						def verify_callback(ck: ChunkInfo, br: BypassReader):
							self.__verify_exported_chunk(ck, br.get_read_len(), br.get_hash())

						bypass_reader = BypassReader(peek_reader, calc_hash=True, hash_method=hash_method)
						yield _OpenedChunk(oc, bypass_reader, functools.partial(verify_callback, oc.chunk, bypass_reader))
					else:
						yield _OpenedChunk(oc, peek_reader, lambda: None)

		with PackFileObjectPool() as pack_file_obj_pool:
			chunk_gen = open_chunk_gen()
			reader = _CombinedChunksReader(chunk_gen)
			try:
				reader_csm(reader)
			finally:
				reader.close()

	def __verify_exported_blob(self, written_size: int, written_hash: str):
		self.__verify_exported_data(lambda: 'blob', self.blob.raw_size, self.blob.hash, written_size, written_hash)

	def __verify_exported_chunk(self, chunk: ChunkInfo, written_size: int, written_hash: str):
		self.__verify_exported_data(lambda: f'chunk {chunk.hash}', chunk.raw_size, chunk.hash, written_size, written_hash)

	def __verify_exported_data(self, what: Callable[[], str], expected_size: int, expected_hash: str, written_size: int, written_hash: str):
		if written_size != expected_size:
			raise VerificationError('raw size mismatched for {} ({}), expected {}, actual written {}'.format(self.file_path, what(), expected_size, written_size))
		if written_hash != expected_hash:
			raise VerificationError('hash mismatched for {} ({}), expected {}, actual written {}'.format(self.file_path, what(), expected_hash, written_hash))
