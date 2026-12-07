#!/usr/bin/env python
# -*- coding: utf-8 -*-

from typing import Optional
from typing_extensions import Protocol
from uuid import UUID
import pathlib

from .loader import Loadable

class RemoteStorageProtocol(Protocol):
    @property
    def uuid(self) -> Optional[UUID]: ...

    dolt_remote: Optional[str] = None
    
class Collection(Loadable, extension="collection", config_dir=pathlib.Path("collections")):
    """
    A set of submission records, such as a playlist or a favorite list.
    """

    type Id = UUID

    uuid: Id
    dolt_remote: Optional[str] = None
