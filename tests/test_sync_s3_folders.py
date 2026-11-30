"""Syncing a project folder keeps folders added from S3 in the UI."""
from unittest.mock import MagicMock

from resgen import ResgenDataset
from resgen.sync.folder import get_remote_datasets, remove_stale_remote_datasets


def dataset(uuid, name, datafile, folder=None, is_folder=False):
    return ResgenDataset(
        None,
        {
            "uuid": uuid,
            "name": name,
            "datafile": datafile,
            "containing_folder": folder,
            "is_folder": is_folder,
        },
    )


def test_s3_folders_survive_a_sync():
    project = MagicMock()
    project.list_datasets.return_value = [
        # Added with "Add S3 Folder": the folder's datafile is its S3 URI.
        dataset("s3f", "proteins", "s3://bkt/proteins", is_folder=True),
        dataset("s3sub", "more", "s3://bkt/proteins/more", "s3f", is_folder=True),
        dataset("a", "1AON.cif", "s3://bkt/proteins/1AON.cif", "s3f"),
        dataset("b", "x.cif", "s3://bkt/proteins/more/x.cif", "s3sub"),
        # A folder made by syncing (or a `resgen manage s3` mount) and its file.
        dataset("mf", "refs", "refs", is_folder=True),
        dataset("c", "hg38.fa", "s3://bkt/refs/hg38.fa", "mf"),
        # A local file that's still on disk, and one that was deleted.
        dataset("d", "kept.bw", "kept.bw"),
        dataset("e", "gone.bw", "gone.bw"),
    ]

    remote = get_remote_datasets(project)
    assert remote["proteins/more/x.cif"]["in_s3_folder"]
    assert not remote["refs/hg38.fa"]["in_s3_folder"]

    local = [{"fullpath": "kept.bw", "name": "kept.bw", "is_folder": False}]
    remove_stale_remote_datasets(project, local, remote)

    deleted = {c.args[0] for c in project.delete_dataset.call_args_list}
    assert deleted == {"mf", "c", "e"}
