"""
material/db/mongodb.py
"""
from datetime import datetime

from config import TZ_CST
from services.mongodb import db_async_material_data
from services.mongodb import db_async_material_log

__all__ = [
    'task_records',
]


class Material:
    """素材存储"""

    def __init__(self):
        self.data_database = db_async_material_data
        self.log_database = db_async_material_log


class MaterialTaskRecords(Material):

    def __init__(self):
        super().__init__()
        self.collection_archive = self.log_database['task_records_archive']
        self.collection_prefix_task_records = 'task_records'

    def collection_name(self, dt: datetime):
        coll_name = f'{self.collection_prefix_task_records}_{dt.year}_{dt.month:02d}'
        return coll_name

    def get_collection(self, dt: datetime = datetime.now(TZ_CST)):
        return self.log_database[self.collection_name(dt)]

    def get_collection_by_name(self, coll_name: str):
        return self.log_database[coll_name]


    def get_range_collection_name(self, start_dt: datetime, end_dt: datetime):
        coll_name_list = []
        current = start_dt.replace(day=1, hour=0, minute=0, second=0, microsecond=0)
        while current <= end_dt:
            coll_name_list.append(self.collection_name(current))
            if current.month == 12:
                current = current.replace(year=current.year + 1, month=1)
            else:
                current = current.replace(month=current.month + 1)
        return coll_name_list

    def get_range_collection(self, start_date: datetime, end_date: datetime):
        collections = [self.log_database[col_name] for col_name in self.get_range_collection_name(start_date, end_date)]
        return collections

    async def list_collection_names(self):
        return await self.log_database.list_collection_names()


task_records = MaterialTaskRecords()
