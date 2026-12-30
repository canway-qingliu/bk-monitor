import pytest
from rest_framework.exceptions import ValidationError

from bkmonitor.utils.tenant import get_local_tenant_id
from metadata.models import ClusterInfo, ESStorage, ResultTableOption
from rum.core.discover.precalculation.storage import RumPrecalculateStorage
from rum.core.handlers.application_helper import RumApplicationHelper
from rum.models import DataLink, RumDataSource
from rum.resources import CreateApplicationResource
from rum.task import tasks


@pytest.fixture
def clusters(mocker, settings):
    settings.RUM_APP_DEFAULT_ES_STORAGE_CLUSTER = -1
    settings.RUM_ELASTICSEARCH_CLUSTER_ID = None
    mocker.patch("rum.models.datalink.bk_biz_id_to_bk_tenant_id", return_value="tenant_a")
    lookup = mocker.patch.object(ClusterInfo.objects, "filter")
    lookup.return_value.order_by.return_value.values_list.return_value = [(1, "_default"), (2, ""), (3, "")]
    return lookup


def test_global_scope_requires_tenant_in_multi_tenant_mode(settings):
    settings.ENABLE_MULTI_TENANT_MODE = True
    with pytest.raises(ValueError, match="bk_tenant_id"):
        DataLink.get_data_link(0)
    assert DataLink.resolve_tenant_id(0, "tenant_a") == "tenant_a"
    settings.ENABLE_MULTI_TENANT_MODE = False
    assert DataLink.resolve_tenant_id(0) == "system"


def test_application_rejects_mismatched_tenant_before_cluster_lookup(mocker, clusters):
    mocker.patch("rum.resources.bk_biz_id_to_bk_tenant_id", return_value="tenant_a")
    mocker.patch("rum.resources.get_request_tenant_id", return_value="tenant_b")
    with pytest.raises(ValidationError):
        CreateApplicationResource().perform_request({"bk_biz_id": 7})
    clusters.assert_not_called()


@pytest.mark.parametrize(
    ("business", "tenant", "legacy", "expected"),
    [(2, 3, 1, 2), (None, 3, 1, 3), (None, None, 2, 2), (None, None, 4, 1)],
)
def test_default_es_precedence(mocker, settings, clusters, business, tenant, legacy, expected):
    settings.RUM_ELASTICSEARCH_CLUSTER_ID = legacy
    lookup = mocker.patch.object(
        DataLink.objects,
        "filter",
        return_value=[
            DataLink(bk_biz_id=0, bk_tenant_id="tenant_a", elasticsearch_cluster_id=tenant),
            DataLink(bk_biz_id=-7, bk_tenant_id="tenant_a", elasticsearch_cluster_id=business),
        ],
    )
    assert RumApplicationHelper.resolve_app_cluster(-7, "tenant_a") == expected
    lookup.assert_called_once_with(bk_tenant_id="tenant_a", bk_biz_id__in=[-7, 0])
    clusters.assert_called_once_with(bk_tenant_id="tenant_a", cluster_type="elasticsearch")


def test_explicit_and_app_defaults_do_not_override_precalculation(mocker, settings, clusters):
    settings.RUM_APP_DEFAULT_ES_STORAGE_CLUSTER = 2
    links = mocker.patch.object(DataLink, "get_data_links", return_value=[DataLink(elasticsearch_cluster_id=3)])
    assert RumApplicationHelper.resolve_app_cluster(7, "tenant_a", 1) == 1
    assert RumApplicationHelper.resolve_app_cluster(7, "tenant_a", -1) == 2
    links.assert_not_called()
    assert RumApplicationHelper.get_default_cluster_id(7, bk_tenant_id="tenant_a") == 3
    clusters.return_value.filter.return_value.exists.return_value = False
    assert RumApplicationHelper.resolve_app_cluster(7, "tenant_a") == 3
    with pytest.raises(ValueError, match="ES"):
        RumApplicationHelper.resolve_app_cluster(7, "tenant_a", 4)


def test_foreign_cluster_does_not_create_index_set(mocker, clusters):
    clusters.return_value.filter.return_value.exists.return_value = False
    mocker.patch("rum.models.datasource.bk_biz_id_to_bk_tenant_id", return_value="tenant_a")
    source = RumDataSource(bk_biz_id=7, app_name="demo")
    create_index = mocker.patch.object(source, "update_or_create_index_set")
    with pytest.raises(ValueError, match="ES"):
        source.create_or_update_result_table(es_storage_cluster=4)
    create_index.assert_not_called()


def test_result_table_and_index_use_resolved_storage(mocker, clusters):
    mocker.patch("rum.models.datasource.bk_biz_id_to_bk_tenant_id", return_value="tenant_a")
    mocker.patch.object(DataLink, "get_data_links", return_value=[DataLink(elasticsearch_cluster_id=2)])
    mocker.patch("rum.models.datasource.get_global_user", return_value="operator")
    mocker.patch("rum.models.datasource.api", mocker.Mock()).metadata.query_cluster_info.return_value = [
        {"cluster_config": {"custom_option": "{}"}}
    ]
    metadata = mocker.patch("rum.models.datasource.resource", mocker.Mock()).metadata
    source = RumDataSource(bk_biz_id=7, app_name="demo")
    mocker.patch.object(ResultTableOption.objects, "filter").return_value.first.return_value = None
    mocker.patch.object(source, "save")
    index = mocker.patch.object(source, "update_or_create_index_set", return_value=(None, None))
    source.create_or_update_result_table()
    params = metadata.create_result_table.call_args.args[0]
    assert params["bk_tenant_id"] == "tenant_a"
    assert params["default_storage_config"]["storage_cluster_id"] == 2
    index.assert_called_once_with(2, None)
    storage = mocker.patch.object(ESStorage.objects, "filter")
    assert source.storage == storage.return_value.first.return_value
    storage.assert_called_once_with(bk_tenant_id="tenant_a", table_id=source.table_id)


def test_precalculation_uses_business_override_per_kind(mocker):
    business = DataLink(
        bk_biz_id=7, pre_calculate_config={"cluster": [{"table_name": "custom_session", "cluster_id": 2}]}
    )
    default = DataLink(
        bk_biz_id=0,
        pre_calculate_config={"cluster": RumPrecalculateStorage._build_default_clusters(1, ("session", "view"))},
    )
    links = mocker.patch.object(DataLink, "get_data_links", return_value=[business, default])
    assert RumPrecalculateStorage.fetch_result_table_ids(7, "session", "tenant_a") == ["custom_session"]
    assert len(RumPrecalculateStorage.fetch_result_table_ids(7, "view", "tenant_a")) == 5
    links.assert_called_with(7, "tenant_a")


def test_conflicting_clusters_never_move_same_table(mocker):
    links = [
        DataLink(
            bk_tenant_id="tenant_a",
            bk_biz_id=scope,
            pre_calculate_config={"cluster": [{"table_name": "shared_view", "cluster_id": cluster}]},
        )
        for scope, cluster in [(0, 1), (7, 2), (8, 2)]
    ]
    mocker.patch.object(RumPrecalculateStorage, "_configured_links", return_value=links)
    reconcile = mocker.patch.object(RumPrecalculateStorage, "_reconcile_tables")
    RumPrecalculateStorage.handle_fields_update("view")
    reconcile.assert_not_called()


def test_async_creation_restores_tenant_and_isolates_precalculation_failures(mocker):
    application = tasks.RumApplication(pk=1, bk_tenant_id="tenant_a", bk_biz_id=7, app_name="demo")
    mocker.patch.object(tasks.RumApplication.objects, "get", return_value=application)
    mocker.patch.object(tasks.RumApplicationConfig, "refresh_k8s")
    mocker.patch.object(tasks, "_report_create_result", create=True)
    retry = mocker.patch.object(tasks.create_application_async, "apply_async")
    contexts = []
    mocker.patch.object(
        application, "apply_datasource", side_effect=lambda config: contexts.append(get_local_tenant_id())
    )

    def ensure(biz_id, kind, need_client, bk_tenant_id):
        contexts.append((kind, get_local_tenant_id(), bk_tenant_id))
        if kind == "session":
            raise RuntimeError("timeout")

    mocker.patch.object(RumPrecalculateStorage, "list_nodes", side_effect=ensure)
    previous = get_local_tenant_id()
    tasks.create_application_async.run(application.pk, {})
    assert contexts == ["tenant_a", ("session", "tenant_a", "tenant_a"), ("view", "tenant_a", "tenant_a")]
    assert get_local_tenant_id() == previous
    retry.assert_not_called()
