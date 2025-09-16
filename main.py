# main.py
from config.settings import BATCH_SIZE, PROCESSING_MODE, ELECTION_STRATEGY
from core.grouper import FullBatchGrouper, IncrementalGrouper
from core.elector import MasterElector
from core.updater import CKUpdater
from clients.clickhouse_client import ck_client

def main():
    # 1. 初始化选举器
    elector = MasterElector(strategy_name=ELECTION_STRATEGY)
    
    # 2. 初始化更新器
    updater = CKUpdater(client=ck_client)
    
    # 3. 根据模式选择分组器
    if PROCESSING_MODE == "full":
        grouper = FullBatchGrouper(client=ck_client)
    else:
        grouper = IncrementalGrouper(client=ck_client, batch_size=BATCH_SIZE)
    
    # 4. 执行打标
    for group in grouper.generate_groups():
        logical_id, master_table = elector.elect(group)
        updater.update_group(group, logical_id, master_table)
    
    print("✅ 同构表打标完成！")

if __name__ == "__main__":
    main()