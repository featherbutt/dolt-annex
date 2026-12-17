from pathlib import Path
from typing import Optional
import uuid

from InquirerPy.separator import Separator

from dolt_annex.config.connection import SSHConnection
from dolt_annex.config.base import Config
from dolt_annex.datatypes.errors import ConfigurationError
from dolt_annex.datatypes.repo import RepoModel
from dolt_annex.filestore.archivefs import ArchiveFSModel
from dolt_annex.filestore.base import FileStore, FileStoreModel
from dolt_annex.filestore.sftp import SftpFileStoreModel
from dolt_annex.filestore.sqlite import SQLiteModel
from dolt_annex.filestore.unionfs import UnionFSModel
from dolt_annex.util.prompts import Choice, choices, text, confirm, filepath


import logging
logger =logging.getLogger(__name__)

class FileStoreSetupError(Exception):
    pass

async def ensure_repo(config: Config, repo_name: str) -> RepoModel:
    try:
        if (repo := config.get_default_repo()) is not None:
            return repo
    except ConfigurationError:
        pass
    filestore = await ensure_filestore(config, repo_name)
    repo = RepoModel(
        name=repo_name,
        uuid=filestore.uuid or uuid.uuid4(),
        filestore=filestore,
    )
    return repo

async def ensure_filestore(config: Config, filestore_name: str) -> FileStoreModel:
    if (filestore := FileStoreModel.load(filestore_name)) is not None:
        return filestore
    
    func = await choices(
        message="""Choose a download strategy:

Local Only - Add files to the local filestore without checking if they already exist remotely. Use this to ensure that downloaded files exist locally.

Remote Only - Add files to the remote filestore without storing them locally. Use this to ensure that downloaded files exist remotely.

Local AND Remote - Always add files to both filestores. Use this to ensure that downloaded files exist both locally and remotely.

Local OR Remote - Add files locally, but skip files that already exist in either location. Use this to ensure that downloaded files have at least one copy while avoiding unnecessary downloads.

Local AND/OR Remote - Add files to both local and remote filestores, but skip files that already exist in either location. Use this to ensure that the remote has a copy while both avoiding unnecessary downloads and maintaining copies of files that are downloaded. 
""",
        choices=[
            Choice(name="Local Only", value=make_new_local_filestore),
            Choice(name="Remote Only", value=make_new_remote_filestore),
            Choice(name="Local AND Remote", value=make_new_local_and_remote_filestore),
            Choice(name="Local OR Remote", value=make_new_local_or_remote_filestore),
            Separator("Local AND/OR Remote (Not Implmemented)"),
            ]
    )
    filestore = await func(config, filestore_name)
    filestore.save()
    return filestore

async def make_new_remote_filestore(config: Config, filestore_name: str) -> FileStoreModel:
    while True:
        url = await text(
            message="Enter the remote filestore URL (sftp://username@hostname:port/path):",
        )
        try:
            filestore_conn = SSHConnection.parse_url(url)
            break
        except ValueError as e:
            print(f"Error: {e}")

    if filestore_conn.password is False:
        while True:
            client_key = await filepath("Enter the path to the client key (leave blank if not applicable):")
            if not client_key:
                break
            client_key_path = Path(client_key).expanduser()
            if not client_key_path.exists():
                proceed = await confirm(
                    message=f"Warning: Client key path '{client_key_path}' does not exist. Proceed anyway?",
                    default=False
                )
                if not proceed:
                    continue
            filestore_conn.client_key = client_key_path
            break

    if filestore_conn.password is False:
        filestore_conn.password = await confirm(
            message="Is a password required for the new remote filestore (or the client key)?",
            default=True
        )

    filestore_model = SftpFileStoreModel(
        name=filestore_name,
        connection=filestore_conn
    )
    
    if has_remote_database(config):
        filestore_model.dolt_remote = config.dolt.default_remote

    try:
        filestore_model.uuid = await get_remote_filestore_uuid(config, filestore_model)
    except Exception as e:
        raise FileStoreSetupError(f"Error retrieving remote filestore UUID: {e}") from e
    
    return filestore_model

async def make_new_local_filestore(config: Config, repo_name: str) -> FileStoreModel:
    filestore=ArchiveFSModel(
        name=repo_name,
        uuid=uuid.uuid4(),
        root=Path("./archivefs"),
        secondary=SQLiteModel(
            root=Path(".")
        )
    )
    return filestore

def has_remote_database(config: Config) -> bool:
    return config.dolt.default_remote is not None

async def make_new_local_and_remote_filestore(config: Config, filestore_name: str) -> FileStoreModel:
    local_filestore = await make_new_local_filestore(config, filestore_name+"_local")
    remote_filestore = await make_new_remote_filestore(config, filestore_name+"_remote")
    union_filestore = UnionFSModel(
        name=filestore_name,
        uuid=uuid.uuid4(),
        children=[local_filestore, remote_filestore],
        write_to_all_children=True,
    )
    if has_remote_database(config):
        union_filestore.dolt_remote = config.dolt.default_remote
    return union_filestore

async def make_new_local_or_remote_filestore(config: Config, filestore_name: str) -> FileStoreModel:
    local_filestore = await make_new_local_filestore(config, filestore_name+"_local")
    remote_filestore = await make_new_remote_filestore(config, filestore_name+"_remote")
    union_filestore = UnionFSModel(
        name=filestore_name,
        uuid=uuid.uuid4(),
        children=[local_filestore, remote_filestore],
        write_to_all_children=False,
    )
    return union_filestore

async def get_remote_filestore_uuid(config: Config, filestore_model: SftpFileStoreModel) -> Optional[FileStore.Id]:
    async with (
        filestore_model.open(config) as filestore,
    ):
        return await filestore.get_remote_uuid()
