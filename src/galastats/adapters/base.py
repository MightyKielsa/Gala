"""Adapter interface for canonical import records."""

from abc import ABC, abstractmethod
from collections.abc import Iterator

from galastats.models import Message


class SourceAdapter(ABC):
    @abstractmethod
    def scan(self) -> None:
        """Read source metadata before translating messages."""

    @abstractmethod
    def messages(self) -> Iterator[Message]:
        """Stream canonical records for selected conversations."""
