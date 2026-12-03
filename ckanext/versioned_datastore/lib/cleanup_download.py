import logging
import os

from ckan.model import Session
from ckan.plugins import toolkit

from ckanext.versioned_datastore.model.downloads import CoreFileRecord

log = logging.getLogger(__name__)


def cleanup_download(resource):
    """
    Remove download files associated with a non-datastore resource.

    The downloads are not being version so when a change is made to the resource the
    download file needs to be regenerated.
    """
    # check if the resource is a datastore resource -
    # datastore resources are regenerated regularly and create a large volume of
    # derivatives, therefore an up to date version is regularly available
    # and do not require cleanup.
    if resource.get('datastore_active') is not False:
        raise ValueError('Resource must not be a datastore resource.')

    resource_id = resource.get('resource_id')
    # set the directory paths
    download_dir = toolkit.config.get('ckanext.versioned_datastore.download_dir')
    custom_dir = toolkit.config.get(
        'ckanext.versioned_datastore.custom_dir', os.path.join(download_dir, 'custom')
    )
    core_records = (
        Session.query(CoreFileRecord)
        .filter(CoreFileRecord.resource_ids_and_versions.has_key(resource_id))
        .all()
    )
    # find every derivative file that contains the resource
    derivative_files = {
        os.path.abspath(derivative.filepath)
        # loop through all core records for this resource
        for record in core_records
        # loop through each derivative of the record
        for derivative in record.derivatives
        # check if the derivatives file is a file that exists in the downloads dir
        if derivative.filepath
        and os.path.commonpath(
            (os.path.realpath(download_dir), os.path.realpath(derivative.filepath))
        )
        == os.path.realpath(download_dir)
        and os.path.isfile(derivative.filepath)
    }

    # remove files if any found
    if len(derivative_files) > 0:
        log.info(f'resource {resource_id}: deleting {len(derivative_files)} files')

        for f in derivative_files:
            try:
                os.remove(f)
            except OSError as e:
                log.error(f'Unable to remove {f}: {e}')

        # set file targets
        file_targets = {os.path.realpath(f) for f in derivative_files}

        # check the custom dir is present
        if os.path.exists(custom_dir):
            # get symlinks that point to associated files
            symlinks = [
                os.path.join(custom_dir, f)
                for f in os.listdir(custom_dir)
                if os.path.islink(os.path.join(custom_dir, f))
            ]
            symlinks = [f for f in symlinks if os.path.realpath(f) in file_targets]
            # remove symlinks if any found
            if len(symlinks) > 0:
                log.info(f'resource {resource_id}: deleting {len(symlinks)} symlinks')
                for f in symlinks:
                    try:
                        os.remove(f)
                    except OSError as e:
                        log.error(f'Unable to remove {f}: {e}')
