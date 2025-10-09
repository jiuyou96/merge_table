import os
import csv
from clickhouse_driver import Client as ClickHouseClient

# ================== 配置区 ==================
CURRENT_DIR = '.'                   # 当前目录，搜索 .sql 文件
OUTPUT_DIR = './results'            # 输出结果目录
CLICKHOUSE_HOST = 'localhost'
CLICKHOUSE_PORT = 29005              # clickhouse-driver 默认使用原生协议端口 9000
CLICKHOUSE_USER = 'default'
CLICKHOUSE_PASSWORD = 'Tr_ds0304#DkgaL0'
CLICKHOUSE_DATABASE = 'data_sets'
# ==========================================

def get_client():
    return ClickHouseClient(
        host=CLICKHOUSE_HOST,
        port=CLICKHOUSE_PORT,
        user=CLICKHOUSE_USER,
        password=CLICKHOUSE_PASSWORD,
        database=CLICKHOUSE_DATABASE,
        compression=False,  # 推荐开启
        settings={'network_timeout': 30}
    )

def execute_query_with_columns(client, sql, parameters=None):
    """
    安全执行查询，返回 (数据行列表, 列名列表)
    兼容 clickhouse-driver 0.2.5 的行为
    """
    try:
        # 使用 with_column_types=True 获取列信息
        result = client.execute(
            sql,
            params=parameters,
            with_column_types=True,
            settings={'with_totals_and_grand_totals': False}
        )

        if not result:
            return [], []

        # result 应该是 (data: List, columns: List[Tuple[name, type]])
        if len(result) < 2:
            # 某些情况下可能只返回数据
            return result[0], []

        data, columns = result[0], result[1]

        # 提取列名
        column_names = [col[0] for col in columns]

        return data, column_names

    except Exception as e:
        # 如果 with_column_types 出错，尝试只获取数据
        print(f"⚠️  with_column_types 失败，回退到普通查询: {e}")
        try:
            data = client.execute(sql, params=parameters)
            # 尝试用 LIMIT 0 获取列名
            preview = client.execute(sql + " LIMIT 0", with_column_types=True)
            column_names = [col[0] for col in preview[1]]
            return data, column_names
        except:
            # 最后兜底：用第一行作为列名（仅当数据极少时）
            if data and isinstance(data[0], (list, tuple)) and all(isinstance(x, str) for x in data[0]):
                return data[1:], data[0]  # 第一行是列名
            return data, [f"col_{i}" for i in range(len(data[0]) if data else 0)]

def main():
    os.makedirs(OUTPUT_DIR, exist_ok=True)
    sql_files = [f for f in os.listdir(CURRENT_DIR) if f.endswith('.sql')]

    if not sql_files:
        print("❌ 未找到任何 .sql 文件。")
        return

    try:
        client = get_client()
        print("✅ 成功连接到 ClickHouse")
    except Exception as e:
        print(f"❌ 连接失败: {e}")
        return

    for sql_file in sql_files:
        base_name = os.path.splitext(sql_file)[0]
        output_csv = os.path.join(OUTPUT_DIR, f"{base_name}.csv")

        print(f"🔍 执行: {sql_file} -> {output_csv}")

        try:
            with open(sql_file, 'r', encoding='utf-8') as f:
                sql_query = f.read().strip()

            if not sql_query:
                print(f"  ⚠️  跳过空文件")
                continue

            # 执行查询，获取数据和列名
            data, column_names = execute_query_with_columns(client, sql_query)

            if not column_names:
                # 如果无法获取列名，使用默认列名
                num_cols = len(data[0]) if data else 0
                column_names = [f"column_{i}" for i in range(num_cols)]

            # 写入 CSV
            with open(output_csv, 'w', encoding='utf-8', newline='') as csvfile:
                writer = csv.writer(csvfile)
                writer.writerow(column_names)
                writer.writerows(data)

            print(f"  ✅ 成功导出 {len(data)} 行到 {output_csv}")

        except Exception as e:
            print(f"  ❌ 执行 {sql_file} 失败: {e}")

    print("✅ 所有 SQL 文件处理完成。")

if __name__ == '__main__':
    main()