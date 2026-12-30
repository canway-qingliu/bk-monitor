from unittest.mock import call

import pytest

from bkmonitor.utils.tenant import get_local_tenant_id, set_local_tenant_id
from constants.common import DEFAULT_TENANT_ID
from metadata.models import DataSource, ESStorage, ResultTableOption
from rum.core.discover.precalculation.storage import RumPrecalculateStorage
from rum.core.handlers.application_helper import RumApplicationHelper
from rum.models import DataLink, RumApplication, RumDataSource
from rum.task import tasks


@pytest.fixture(autouse=True)
def default_settings(settings):
    settings.RUM_APP_DEFAULT_ES_STORAGE_CLUSTER = -1
    settings.RUM_ELASTICSEARCH_CLUSTER_ID = None


@pytest.mark.parametrize(
    ("business", "expected"),
    [(DataLink(bk_biz_id=-7, elasticsearch_cluster_id=2), 2), (None, 3), (DataLink(bk_biz_id=-7), 1)],
)
def test_default_es_only_uses_global_link_if_business_link_is_absent(mocker, settings, business, expected):
    settings.ENABLE_MULTI_TENANT_MODE = True
    settings.RUM_ELASTICSEARCH_CLUSTER_ID = 1
    lookup = mocker.patch.object(DataLink.objects, "filter")
    lookup.return_value.first.side_effect = [business, DataLink(bk_biz_id=0, elasticsearch_cluster_id=3)]
    assert RumApplicationHelper.resolve_app_cluster(-7) == expected
    calls = [call(bk_biz_id=-7)]
    if business is None:
        calls.append(call(bk_biz_id=0))
    assert lookup.call_args_list == calls


def test_metadata_fallback_uses_business_tenant(mocker, settings):
    mocker.patch.object(DataLink, "get_data_link", return_value=None)
    resolve = mocker.patch("rum.core.handlers.application_helper.bk_biz_id_to_bk_tenant_id", return_value="tenant_a")
    metadata = mocker.patch("rum.core.handlers.application_helper.resource", mocker.Mock()).metadata
    metadata.query_cluster_info.return_value = [
        {"cluster_config": {"cluster_id": 1, "registered_system": "other"}},
        {"cluster_config": {"cluster_id": 2, "registered_system": "_default"}},
    ]
    assert RumApplicationHelper.get_default_storage_config(7)["es_storage_cluster"] == 2
    resolve.assert_called_once_with(7)
    metadata.query_cluster_info.assert_called_once_with(
        bk_tenant_id="tenant_a", cluster_type="elasticsearch", registered_system=settings.APP_CODE
    )
    metadata.query_cluster_info.return_value = []
    with pytest.raises(ValueError, match="ES"):
        RumApplicationHelper.resolve_app_cluster(7)


def test_explicit_and_app_defaults_do_not_override_global_storage(mocker, settings):
    settings.RUM_APP_DEFAULT_ES_STORAGE_CLUSTER = 2
    lookup = mocker.patch.object(DataLink, "get_data_link", return_value=DataLink(elasticsearch_cluster_id=3))
    assert RumApplicationHelper.resolve_app_cluster(7, 1) == 1
    assert RumApplicationHelper.resolve_app_cluster(7, -1) == 2
    lookup.assert_not_called()
    assert RumApplicationHelper.get_default_cluster_id(0) == 3
    lookup.assert_called_once_with(0)


def test_global_fallback_never_resolves_a_business_tenant(mocker, settings):
    settings.ENABLE_MULTI_TENANT_MODE = True
    mocker.patch.object(DataLink, "get_data_link", return_value=None)
    resolve = mocker.patch("rum.core.handlers.application_helper.bk_biz_id_to_bk_tenant_id")
    metadata = mocker.patch("rum.core.handlers.application_helper.resource", mocker.Mock()).metadata
    settings.RUM_ELASTICSEARCH_CLUSTER_ID = 9
    assert RumApplicationHelper.get_default_cluster_id(0) == 9
    metadata.query_cluster_info.assert_not_called()
    settings.RUM_ELASTICSEARCH_CLUSTER_ID = None
    metadata.query_cluster_info.return_value = [{"cluster_config": {"cluster_id": 3, "registered_system": "_default"}}]
    assert RumApplicationHelper.get_default_cluster_id(0) == 3
    assert metadata.query_cluster_info.call_args.kwargs["bk_tenant_id"] == DEFAULT_TENANT_ID
    resolve.assert_not_called()


@pytest.fixture
def source(mocker):
    mocker.patch("rum.models.datasource.bk_biz_id_to_bk_tenant_id", return_value="tenant_a")
    mocker.patch("rum.models.datasource.get_global_user", return_value="operator")
    mocker.patch.object(ResultTableOption.objects, "filter").return_value.first.return_value = None
    source = RumDataSource(bk_biz_id=7, app_name="demo")
    mocker.patch.object(source, "save")
    mocker.patch.object(source, "update_or_create_index_set", return_value=(None, None))
    return source


def test_unavailable_cluster_does_not_create_index_set(mocker, source):
    mocker.patch("rum.models.datasource.api", mocker.Mock()).metadata.query_cluster_info.return_value = []
    with pytest.raises(ValueError, match="ES"):
        source.create_or_update_result_table(es_storage_cluster=4)
    source.update_or_create_index_set.assert_not_called()


def test_result_table_and_index_use_resolved_storage(mocker, source):
    mocker.patch.object(DataLink, "get_data_link", return_value=DataLink(elasticsearch_cluster_id=2))
    mocker.patch("rum.models.datasource.api", mocker.Mock()).metadata.query_cluster_info.return_value = [
        {"cluster_config": {"custom_option": "{}"}}
    ]
    metadata = mocker.patch("rum.models.datasource.resource", mocker.Mock()).metadata
    source.create_or_update_result_table(es_storage_cluster=-1)
    params = metadata.create_result_table.call_args.args[0]
    assert params["bk_tenant_id"] == "tenant_a"
    assert params["default_storage_config"]["storage_cluster_id"] == 2
    source.update_or_create_index_set.assert_called_once_with(2, None)


def test_different_businesses_share_precalculation_despite_distinct_raw_es(mocker):
    links = {
        0: DataLink(pk=1, bk_biz_id=0, elasticsearch_cluster_id=9),
        7: DataLink(bk_biz_id=7, elasticsearch_cluster_id=2),
        -8: DataLink(bk_biz_id=-8, elasticsearch_cluster_id=3),
    }
    lookup = mocker.patch.object(DataLink, "get_data_link", side_effect=links.get)
    assert RumApplicationHelper.resolve_app_cluster(7) == 2
    assert RumApplicationHelper.resolve_app_cluster(-8) == 3
    lookup.reset_mock()
    mocker.patch.object(RumApplication.objects, "filter").return_value.exists.return_value = True
    mocker.patch("rum.core.discover.precalculation.storage.transaction.atomic")
    mocker.patch.object(DataLink.objects, "select_for_update").return_value.get.return_value = links[0]
    save = mocker.patch.object(links[0], "save")
    mocker.patch.object(RumPrecalculateStorage, "_es_cluster_ids", return_value={2, 3, 9})
    storages = mocker.patch.object(ESStorage.objects, "filter", return_value=[])
    create = mocker.patch.object(RumPrecalculateStorage, "create_storage_table")
    create.return_value.storage_cluster_id = 9
    first = RumPrecalculateStorage(7, "first", "session", need_client=False)
    storages.return_value = [ESStorage(table_id=key.split("-", 1)[1], storage_cluster_id=9) for key in first.id_mapping]
    second = RumPrecalculateStorage(-8, "second", "session", need_client=False)
    assert first.storage_cluster_id == second.storage_cluster_id == 9
    assert first.id_mapping == second.id_mapping
    assert create.call_count == len(first.id_mapping) == RumPrecalculateStorage.DEFAULT_STORAGE_DISPERSED_COUNT
    assert all(request == call(0) for request in lookup.call_args_list)
    save.assert_called_once_with(update_fields=["pre_calculate_config"])
    assert not links[7].pre_calculate_config and not links[-8].pre_calculate_config


@pytest.mark.parametrize("operation", ["list_nodes", "handle_fields_update"])
def test_global_storage_restores_worker_context_on_failure(operation, mocker):
    def fail_lookup(table_kind):
        assert get_local_tenant_id() == DEFAULT_TENANT_ID
        raise RuntimeError("metadata unavailable")

    mocker.patch.object(RumPrecalculateStorage, "fetch_cluster_simple_infos", side_effect=fail_lookup)
    previous = get_local_tenant_id()
    try:
        set_local_tenant_id("tenant_a")
        with pytest.raises(RuntimeError, match="metadata unavailable"):
            if operation == "list_nodes":
                RumPrecalculateStorage.list_nodes("view", need_client=False)
            else:
                RumPrecalculateStorage.handle_fields_update("view")
        assert get_local_tenant_id() == "tenant_a"
    finally:
        set_local_tenant_id(previous)


def test_precalculation_data_id_uses_admin_space(mocker, settings):
    settings.BKAPP_ADMIN_BIZ_ID = 17
    lookup = mocker.patch.object(DataSource.objects, "filter")
    lookup.return_value.first.return_value = None
    metadata = mocker.patch("rum.core.discover.precalculation.storage.resource", mocker.Mock()).metadata
    metadata.create_data_id.return_value = {"bk_data_id": 42}
    mocker.patch("rum.core.discover.precalculation.storage.get_global_user", return_value="operator")
    assert RumPrecalculateStorage.create_data_id("shared_view") == 42
    lookup.assert_called_once_with(data_name="shared_view", bk_tenant_id=DEFAULT_TENANT_ID)
    assert metadata.create_data_id.call_args.args[0]["bk_tenant_id"] == DEFAULT_TENANT_ID
    assert metadata.create_data_id.call_args.args[0]["bk_biz_id"] == 17


def test_conflicting_clusters_for_the_same_table_do_not_trigger_storage_changes(mocker):
    clusters = [{"table_name": "shared_view", "cluster_id": 1}, {"table_name": "shared_view", "cluster_id": 2}]
    link = DataLink(bk_biz_id=0, pre_calculate_config={"cluster": clusters})
    mocker.patch.object(DataLink, "get_data_link", return_value=link)
    storage = mocker.patch.object(ESStorage.objects, "filter")
    with pytest.raises(ValueError, match="分表名称重复"):
        RumPrecalculateStorage.handle_fields_update("view")
    storage.assert_not_called()


def test_async_creation_isolates_precalculation_failures(mocker):
    application = tasks.RumApplication(pk=1, bk_tenant_id="tenant_a", bk_biz_id=7, app_name="demo")
    mocker.patch.object(tasks.RumApplication.objects, "get", return_value=application)
    mocker.patch.object(tasks.RumApplicationConfig, "refresh_k8s")
    mocker.patch.object(tasks, "_report_create_result", create=True)
    retry = mocker.patch.object(tasks.create_application_async, "apply_async")
    apply = mocker.patch.object(application, "apply_datasource")
    nodes = mocker.patch.object(RumPrecalculateStorage, "list_nodes", side_effect=[RuntimeError("timeout"), None])
    tasks.create_application_async.run(application.pk, {})
    apply.assert_called_once_with({})
    assert nodes.call_args_list == [call("session", need_client=False), call("view", need_client=False)]
    retry.assert_not_called()
