import dataclasses
import enum
from typing import Tuple, List, Literal, cast, TYPE_CHECKING

from prime_backup.compressors import CompressMethod

_ModeR = Literal['r:', 'r:gz', 'r:bz2', 'r:xz']
_ModeW = Literal['w:', 'w:gz', 'w:bz2', 'w:xz']


@dataclasses.dataclass(frozen=True)
class _TarFormatItem:
	extension: str
	extra_extensions: Tuple[str, ...]
	mode_extra: str
	compress_method: CompressMethod

	@property
	def all_extensions(self) -> List[str]:
		return [self.extension, *self.extra_extensions]

	@property
	def mode_r(self) -> _ModeR:
		return cast(_ModeR, 'r' + self.mode_extra)

	@property
	def mode_w(self) -> _ModeW:
		return cast(_ModeW, 'w' + self.mode_extra)


class TarFormat(enum.Enum):
	plain = _TarFormatItem('.tar', (), ':', CompressMethod.plain)
	gzip = _TarFormatItem('.tar.gz', ('.tgz',), ':gz', CompressMethod.plain)
	bz2 = _TarFormatItem('.tar.bz2', ('.tbz2',), ':bz2', CompressMethod.plain)
	lzma = _TarFormatItem('.tar.xz', ('.txz',), ':xz', CompressMethod.plain)
	zstd = _TarFormatItem('.tar.zst', ('.tar.zstd', '.tzst', '.tzstd'), ':', CompressMethod.zstd)

	if TYPE_CHECKING:
		value: _TarFormatItem

	def matches_file_name(self, name: str) -> bool:
		return name.lower().endswith(tuple(self.value.all_extensions))


def __validate_tar_formats():
	for tf in TarFormat:
		for ext in tf.value.all_extensions:
			if not ext.startswith('.'):
				raise AssertionError('bad extension that does not start with "." for {}: {}'.format(tf, ext))


__validate_tar_formats()
