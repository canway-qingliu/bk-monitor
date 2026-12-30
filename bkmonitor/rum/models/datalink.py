"""
Tencent is pleased to support the open source community by making 蓝鲸智云 - 监控平台 (BlueKing - Monitor) available.
Copyright (C) 2017-2025 Tencent. All rights reserved.
Licensed under the MIT License (the "License"); you may not use this file except in compliance with the License.
You may obtain a copy of the License at http://opensource.org/licenses/MIT
Unless required by applicable law or agreed to in writing, software distributed under the License is distributed on
an "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
specific language governing permissions and limitations under the License.
"""

from django.db import models

from bkmonitor.utils.db import JsonField

GLOBAL_CONFIG_BK_BIZ_ID = 0


class DataLink(models.Model):
    """
    数据链路配置
    预计算只使用全局配置（bk_biz_id=0），所有业务共享分表，每张表可独立指定 ES 集群。
    {
        "cluster": [
            {
                "cluster_id": 1,
                "table_name": "rum_global_session_precalculate_auto_1"
            },
            {
                "cluster_id": 2,
                "table_name": "rum_global_session_precalculate_auto_2"
            },
            {
                "cluster_id": 3,
                "table_name": "rum_global_session_precalculate_auto_3"
            }
        ]
    }
    """

    bk_biz_id = models.IntegerField("业务id", unique=True)
    kafka_cluster_id = models.IntegerField("kafka集群id", null=True)
    elasticsearch_cluster_id = models.IntegerField(
        "默认ES集群ID(在快速创建应用、创建默认预计算集群时会用到)", null=True
    )
    pre_calculate_config = JsonField("RUM 预计算数据存储配置", null=True)

    @classmethod
    def get_data_link(cls, bk_biz_id: int):
        data_link = cls.objects.filter(bk_biz_id=bk_biz_id).first()
        if data_link or bk_biz_id == GLOBAL_CONFIG_BK_BIZ_ID:
            return data_link
        return cls.objects.filter(bk_biz_id=GLOBAL_CONFIG_BK_BIZ_ID).first()

    @classmethod
    def create_global(cls, **kwargs):
        data_link, _ = cls.objects.get_or_create(bk_biz_id=GLOBAL_CONFIG_BK_BIZ_ID, defaults=kwargs)
        return data_link

    def to_json(self):
        return {
            "elasticsearch_cluster_id": self.elasticsearch_cluster_id,
        }
