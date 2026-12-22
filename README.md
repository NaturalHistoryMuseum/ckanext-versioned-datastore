<!--header-start-->
<picture>
  <source media="(prefers-color-scheme: dark)" srcset="https://data.nhm.ac.uk/images/nhm_logo.svg">
  <source media="(prefers-color-scheme: light)" srcset="https://data.nhm.ac.uk/images/nhm_logo_black.svg">
  <img alt="The Natural History Museum logo." src="https://data.nhm.ac.uk/images/nhm_logo_black.svg" align="left" width="150px" height="100px" hspace="40">
</picture>

# ckanext-versioned-datastore

[![Tests](https://img.shields.io/github/actions/workflow/status/NaturalHistoryMuseum/ckanext-versioned-datastore/tests.yml?style=flat-square)](https://github.com/NaturalHistoryMuseum/ckanext-versioned-datastore/actions/workflows/tests.yml)
[![Coveralls](https://img.shields.io/coveralls/github/NaturalHistoryMuseum/ckanext-versioned-datastore/main?style=flat-square)](https://coveralls.io/github/NaturalHistoryMuseum/ckanext-versioned-datastore)
[![CKAN](https://img.shields.io/badge/ckan-2.9.7-orange.svg?style=flat-square)](https://github.com/ckan/ckan)
[![Python](https://img.shields.io/badge/python-3.6%20%7C%203.7%20%7C%203.8-blue.svg?style=flat-square)](https://www.python.org/)
[![Docs](https://img.shields.io/readthedocs/ckanext-versioned-datastore?style=flat-square)](https://ckanext-versioned-datastore.readthedocs.io)

_A CKAN extension providing a versioned datastore using MongoDB and Elasticsearch_

<!--header-end-->

# Overview

<!--overview-start-->
This plugin provides a complete replacement for ckan's datastore plugin and therefore shouldn't be used in conjunction with it.
Rather than storing data in PostgreSQL, resource data is stored in MongoDB and then made available to frontend APIs using Elasticsearch.

This allows this plugin to:

  - provide full versioning of resource records - records can be updated when new resource data is uploaded without preventing access to the old data
  - expose advanced search features using Elasticsearch's extensive feature set
  - achieve fast search response times, particularly when compared to PostgreSQL, due Elasticsearch's search performance
  - store large resources (millions of rows) and still provide high speed search responses
  - store complex data as both MongoDB and Elasticsearch are JSON based, allowing object nesting and arrays

This plugin is built on [Splitgill](https://github.com/NaturalHistoryMuseum/splitgill).

<!--overview-end-->

# Installation

<!--installation-start-->
Path variables used below:
- `$INSTALL_FOLDER` (i.e. where CKAN is installed), e.g. `/usr/lib/ckan/default`
- `$CONFIG_FILE`, e.g. `/etc/ckan/default/development.ini`

## Installing from PyPI

```shell
pip install ckanext-versioned-datastore
```

## Installing from source

1. Clone the repository into the `src` folder:
   ```shell
   cd $INSTALL_FOLDER/src
   git clone https://github.com/NaturalHistoryMuseum/ckanext-versioned-datastore.git
   ```

2. Activate the virtual env:
   ```shell
   . $INSTALL_FOLDER/bin/activate
   ```

3. Install via pip:
   ```shell
   pip install $INSTALL_FOLDER/src/ckanext-versioned-datastore
   ```

### Installing in editable mode

Installing from a `pyproject.toml` in editable mode (i.e. `pip install -e`) requires `setuptools>=64`; however, CKAN 2.9 requires `setuptools==44.1.0`. See [our CKAN fork](https://github.com/NaturalHistoryMuseum/ckan) for a version of v2.9 that uses an updated setuptools if this functionality is something you need.

## Post-install setup

1. Add 'versioned_datastore' to the list of plugins in your `$CONFIG_FILE`:
   ```ini
   ckan.plugins = ... versioned_datastore
   ```

2. Install `lessc` globally:
   ```shell
   npm install -g "less@~4.1"
   ```

## Other requirements

At the version of [splitgill](https://github.com/NaturalHistoryMuseum/splitgill) this plugin uses, you will also need to install:
  - MongoDB 4.x
  - Elasticsearch 6.7.x (6.x is probably ok, but untested)

This plugin also requires CKAN's job queue, which is included in recent versions of CKAN or can be added to older versions using the ckanext-rq plugin.

<!--installation-end-->

# Configuration

<!--configuration-start-->
There are a number of options that can be specified in your .ini config file.

All options should be prefixed with `ckanext.versioned_datastore.`, but this has been omitted below for brevity (e.g. `elasticsearch_hosts` should be provided in the configuration file as `ckanext.versioned_datastore.elasticsearch_hosts`).

## Elasticsearch

| Name                     | Required | Description                                                                                                                                                          | Example                             |
|--------------------------|----------|----------------------------------------------------------------------------------------------------------------------------------------------------------------------|-------------------------------------|
| `elasticsearch_hosts`    | Required | A comma separated list of elasticsearch server hosts                                                                                                                 | `1.2.3.4,1.5.4.3,es.mydomain.local` |
| `elasticsearch_port`     | Required | The port for to use for the elasticsearch server hosts listed in the elasticsearch_hosts option                                                                      | `9200`                              |
| `elasticsearch_apikey`   | Optional | API key for accessing the ES cluster. Can also be provided via env var (`VDS_ELASTICSEARCH_APIKEY`). Takes precedence over username + password if both are provided. | `ABCD1234abcd`                      |
| `elasticsearch_username` | Optional | Username for accessing the ES cluster. Can also be provided via env var (`VDS_ELASTICSEARCH_USERNAME`). Only used if password is set. Default is `elastic`.          | `elastic`                           |
| `elasticsearch_password` | Optional | Password for accessing the ES cluster. Can also be provided via env var (`VDS_ELASTICSEARCH_PASSWORD`).                                                              | `password123`                       |
| `elasticsearch_certs`    | Optional | Path to CA cert bundle for authenticating connections to the ES cluster. Off by default.                                                                             | `/path/to/http_ca.crt`              |

## MongoDB

| Name                   | Required                         | Description                                                                                                               | Example                     |
|------------------------|----------------------------------|---------------------------------------------------------------------------------------------------------------------------|-----------------------------|
| `mongo_uri`            | Required if `mongo_host` not set | Full connection string for mongo server. Takes precedence over `mongo_host` and `mongo_port`.                             | `mongodb://localhost:1234/` |
| `mongo_host`           | Required if `mongo_uri` not set  | The mongo server host                                                                                                     | `10.54.24.10`               |
| `mongo_port`           | Optional                         | The port to use to connect to the mongo host                                                                              | `27017`                     |
| `mongo_database`       | Required                         | The name of the mongo database to use to store datastore data in                                                          | `nhm`                       |
| `mongo_auth_mechanism` | Optional                         | Authentication mechanism to use, if any. Omit to disable. Currently only `SCRAM-SHA-1` and `SCRAM-SHA-256` are supported. | `SCRAM-SHA-256`             |
| `mongo_username`       | Optional                         | Username for accessing the Mongo database. Can also be provided via env var (`VDS_MONGO_USERNAME`).                       | `myusername`                |
| `mongo_password`       | Optional                         | Password for accessing the Mongo database. Can also be provided via env var (`VDS_MONGO_PASSWORD`).                       | `password123`               |
| `mongo_auth_source`    | Optional                         | Mongo database containing authentication data. Omit to use the default (`admin`).                                         | `admin`                     |

## Cache

This extension uses a cache to store some frequently-accessed data such as lists of public resource IDs. It's configured using [ckantools](https://ckantools.readthedocs.io/en/latest/usage/cache), which basically passes the options directly to a beaker region. You can therefore pass any option you'd use to configure a beaker region (e.g. `type`, `expire`). Example options:

| Name           | Required | Description                                                                              | Example                    |
|----------------|----------|------------------------------------------------------------------------------------------|----------------------------|
| `cache.type`   | Required | Type of cache for storing frequently-accessed search helpers (e.g. public resource IDs). | `ext:redis`                |
| `cache.expire` | Required | Length of time the data will be cached for in seconds.                                   | `3600`                     |
| `cache.url`    | Optional | URL for the cache, e.g. for use with Redis.                                              | `redis://localhost:6379/2` |

## Other

| Name                        | Required | Description                                                                                                                                        | Example                                                      |
|-----------------------------|----------|----------------------------------------------------------------------------------------------------------------------------------------------------|--------------------------------------------------------------|
| `dwc_core_extension_name`   | Required | The name of the DwC core extension to use, as defined in [dwc/writer.py](/ckanext/versioned_datastore/lib/downloads/dwc/writer.py).                | `gbif_occurrence`                                            |
| `dwc_extension_names`       | Required | A comma-separated list of (non-core) DwC extension names, as defined in [dwc/writer.py](/ckanext/versioned_datastore/lib/downloads/dwc/writer.py). | `gbif_multimedia`                                            |
| `dwc_org_name`              | Required | The organisation name to use in DwC-A metadata. Default: the value of `ckanext.doi.publisher` or `ckan.site_title`                                 | `The Natural History Museum`                                 |
| `dwc_org_email`             | Required | The contact email to use in DwC-A metadata. Default: the value of `smtp.mail_from`                                                                 | `contact@yoursite.com`                                       |
| `dwc_default_license`       | Required | The license to use in DwC-A metadata if the resources have differing licenses or no license is specified. Default: `null`                          | `http://creativecommons.org/publicdomain/zero/1.0/legalcode` |
| `dwc_schema_cache`          | Optional | Path to save cached Schema objects.                                                                                                                | `/path/to/schema/storage`                                    |
| `download_dir`              | Required | Location to store generated download files.                                                                                                        | `/path/to/downloads`                                         |
| `custom_dir`                | Required | Location to store download symlinks with custom names.                                                                                             | `/path/to/downloads/custom`                                  |
| `sg_prefix`                 | Required | The prefix to use for index names in splitgill.                                                                                                    | `nhm-`                                                       |
| `query_log_enabled`         | Optional | Enables a log of search queries.                                                                                                                   | `True`                                                       |
| `query_log_path`            | Optional | Set the path of the query log directory.                                                                                                           | `/path/to/query_logs/`                                       |
| `query_log_rotate_at_bytes` | Optional | When a query log file reaches this size, create a new one. Default 5MB.                                                                            | `52428800`                                                   |
| `query_log_backup_count`    | Optional | Keep this many previous query log files. Default 5.                                                                                                | `5`                                                          |

<!--configuration-end-->

# Usage

<!--usage-start-->
A brief tour!

The plugin automatically detects resources on upload that can be added to the datastore.
This is accomplished using the resource format.
Currently the accepted formats are:

- CSV - csv, application/csv
- TSV - tsv
- XLS (old excel) - xls, application/vnd.ms-excel
- XLSX (new excel) - xlsx, application/vnd.openxmlformats-officedocument.spreadsheetml.sheet

If one of these formats is used then an attempt will be made to add the uploaded or URL to the datastore.
Note that only the first sheet in multisheet XLS and XLSX files will be processed.

Adding data to the datastore is accomplished in two steps:

1. Ingesting the records into MongoDB. A document is used per unique record ID to store all versions and the documents for a specific resource are stored in a collection named after the resource's ID. For more information on the structure of these documents see the [Splitgill](https://github.com/NaturalHistoryMuseum/splitgill) repository for more details.
2. Indexing the documents from MongoDB into Elasticsearch. One indexed is used for all versions of the records and a document in Elasticsearch is created per version of each record. The index is named after the resource's ID with the configured prefix prepended. For more information on the structure of these indexed documents see the [Splitgill](https://github.com/NaturalHistoryMuseum/splitgill) repository for more details.

The ingesting and indexing is completed in the background using the CKAN's job queue.

Once data has been added to the datastore it can be searched using the `datastore_search` or more advanced `datastore_search_raw` actions.
The `datastore_search` action closely mirrors the default CKAN datastore action of the same name.
The `datastore_search_raw` action allows users to query the datastore using raw Elasticsearch queries, unlocking the full range of features it provides.

## Actions

All of this extension's actions are [fully documented](https://ckanext-versioned-datastore.readthedocs.io/en/latest/usage/actions), including all parameters and results.

## Commands

### `vds`

1. `initdb`: ensure the tables needed by this plugin exist.
    ```bash
    ckan -c $CONFIG_FILE versioned-datastore initdb
    ```

2. `reindex`: reindex either a specific resource or all resources.
    ```bash
    ckan -c $CONFIG_FILE versioned-datastore reindex $OPTIONAL_RESOURCE_ID
    ```

## Interfaces

### `IVersionedDatastore`
This is the most general interface.

Here is a brief overview of its functions:

  - `datastore_modify_data_dict` - allows modification of the data dict before it is validated and used to create the search object
  - `datastore_modify_search` - allows modifications to the search before it is made. This is kind of analogous to `IDatastore.datastore_search` however instead of passing around a query dict, instead an elasticsearch-dsl `Search` object is passed around
  - `datastore_modify_result` - allows modifications to the result after the search
  - `datastore_modify_fields` - allows modification of the field definitions before they are returned with the results of a datastore_search
  - `datastore_modify_index_doc` - allows the modification of a resource's data during indexing
  - `datastore_is_read_only_resource` - allows implementors to designate certain resources as read only
  - `datastore_after_indexing` - allows implementors to hook onto the completion of an indexing task

See the interface definition in this plugin for more details about these functions.

### `IVersionedDatastoreQuery`
This interface handles hooks and functions specifically relating to search queries.

  - `get_query_schemas` - allows registering custom query schemas

### `IVersionedDatastoreDownloads`
This interface handles hooks and functions specifically relating to downloads.

  - `download_modify_notifier_start_templates` - modify the templates used when sending notifications that a download has started
  - `download_modify_notifier_end_templates` - modify the templates used when sending notifications that a download has ended
  - `download_modify_notifier_error_templates` - modify the templates used when sending notifications that a download has failed
  - `download_modify_notifier_template_context` - modify the context/variables used to populate the notification templates
  - `download_derivative_generators` - extend or modify the list of derivative generators
  - `download_file_servers` - extend or modify the list of file servers
  - `download_notifiers` - extend or modify the list of notifiers
  - `download_data_transformations` - extend or modify the list of data transformations
  - `download_modify_manifest` - modify the manifest included in the download file
  - `download_before_run` - modify args before any search is run or files generated
  - `download_after_run` - hook notifying that a download has finished (whether failed or completed)

<!--usage-end-->

# Testing

<!--testing-start-->
There is a Docker compose configuration available in this repository to make it easier to run tests. The ckan image uses the Dockerfile in the `docker/` folder.

To run the tests against ckan 2.9.x on Python3:

1. Build the required images:
   ```shell
   docker compose build
   ```

2. Then run the tests.
   The root of the repository is mounted into the ckan container as a volume by the Docker compose
   configuration, so you should only need to rebuild the ckan image if you change the extension's
   dependencies.
   ```shell
   docker compose run ckan
   ```

<!--testing-end-->
