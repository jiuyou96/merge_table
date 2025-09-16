# core/fingerprinter.py
import hashlib
from typing import List, Set


def compute_fingerprint(field_names: List[str], delimiter: str = "\x1f") -> str:
    """
    根据字段名列表计算表结构指纹
    规则：去重 → 排序 → 用特殊字符分隔 → 拼接 → MD5(32位小写hex)

    :param field_names: 字段名列表
    :param delimiter: 分隔符，默认为 ASCII Unit Separator (US)
    :return: 32位小写MD5字符串
    """
    if not field_names:
        return ""

    # 去重 + 转小写 + 去空格
    unique_sorted_fields = sorted(set(str(f).strip().lower() for f in field_names))

    # 关键：使用不可见但唯一的分隔符（避免业务字段含逗号等）
    # \x1f 是 ASCII 'Unit Separator'，几乎不会出现在字段名中
    concatenated = delimiter.join(unique_sorted_fields)

    md5 = hashlib.md5()
    md5.update(concatenated.encode("utf-8"))
    return md5.hexdigest()



def safe_compute_fingerprint_from_csv(csv_field_str: str, delimiter: str = ",") -> str:
    """
    从 CSV 字符串（如 'col1,col2,col3'）安全计算指纹
    处理空值、空格、大小写

    :param csv_field_str: 字段名CSV字符串
    :param delimiter: 分隔符，默认逗号
    :return: MD5指纹
    """
    if not csv_field_str or not csv_field_str.strip():
        return ""

    try:
        fields = [f.strip() for f in csv_field_str.split(delimiter) if f.strip()]
        return compute_fingerprint(fields)
    except Exception as e:
        print(f"⚠️ 指纹计算失败: '{csv_field_str}' | 错误: {e}")
        return ""