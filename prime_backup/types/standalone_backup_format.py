import dataclasses
import enum
import os
from typing import Optional, Union, TYPE_CHECKING

from prime_backup.types.tar_format import TarFormat
from prime_backup.utils.path_like import PathLike


@dataclasses.dataclass(frozen=True)
class ZipFormat:
	extension: str

	def matches_file_name(self, name: str) -> bool:
		return name.lower().endswith(self.extension)


class StandaloneBackupFormat(enum.Enum):
	tar = TarFormat.plain
	tar_gz = TarFormat.gzip
	tar_bz2 = TarFormat.bz2
	tar_xz = TarFormat.lzma
	tar_zst = TarFormat.zstd
	zip = ZipFormat('.zip')

	if TYPE_CHECKING:
		value: Union[TarFormat, ZipFormat]

	@classmethod
	def from_file_name(cls, file: PathLike) -> Optional['StandaloneBackupFormat']:
		name = os.path.basename(file)
		for ebf in cls:
			if ebf.value.matches_file_name(name):
				return ebf
		return None
