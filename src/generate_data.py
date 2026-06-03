import pandas as pd
import random
from faker import Faker
from datetime import datetime, timedelta

def generate_ecommerce_data(num_records=100000, output_file='data/user_behavior.csv'):
    print(f"🚀 开始生成 {num_records} 条电商用户行为模拟数据...")
    fake = Faker('zh_CN')
    
    # 模拟基础池：1000个用户，500个商品，20个类目
    user_ids = [random.randint(10000, 11000) for _ in range(1000)]
    item_category_map = {item_id: random.randint(100, 120) for item_id in range(50000, 50500)}
    item_ids = list(item_category_map.keys())
    
    # 定义电商行为漏斗权重 (浏览 80%, 加购 10%, 收藏 5%, 购买 5%)
    behaviors = ['pv', 'cart', 'fav', 'buy']
    weights = [0.80, 0.10, 0.05, 0.05]
    
    # 设定时间范围：过去 30 天
    end_time = datetime.now()
    start_time = end_time - timedelta(days=30)
    
    data = []
    
    # 批量生成数据
    for i in range(num_records):
        user = random.choice(user_ids)
        item = random.choice(item_ids)
        category = item_category_map[item]
        behavior = random.choices(behaviors, weights=weights)[0]
        
        # 随机生成时间戳并格式化
        random_seconds = random.randint(0, int((end_time - start_time).total_seconds()))
        action_time = start_time + timedelta(seconds=random_seconds)
        timestamp_str = action_time.strftime("%Y-%m-%d %H:%M:%S")
        
        data.append([user, item, category, behavior, timestamp_str])
        
        if (i + 1) % 20000 == 0:
            print(f"   已生成 {i + 1} 条数据...")

    # 使用 Pandas 快速写入 CSV
    print("💾 正在将数据写入 CSV 文件...")
    df = pd.DataFrame(data, columns=['user_id', 'item_id', 'category_id', 'behavior_type', 'timestamp'])
    
    # 按时间排序，让数据看起来更真实
    df = df.sort_values(by='timestamp')
    df.to_csv(output_file, index=False)
    print(f"✅ 生成完毕！文件已保存至: {output_file}")

if __name__ == "__main__":
    # 默认生成 20 万条数据，你可以随意修改这个数字
    generate_ecommerce_data(200000)