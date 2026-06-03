from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, countDistinct, desc, round

def create_spark_session():
    """初始化 Spark 会话，接入 Hadoop HDFS"""
    spark = SparkSession.builder \
        .appName("Spark_Web_User_Shopping_Behavior_Analysis") \
        .master("local[*]") \
        .config("spark.hadoop.validateOutputSpecs", "false") \
        .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark

def analyze_user_behavior(spark):
    print("==================================================")
    print("   开始运行《Spark框架下的网站用户购物行为分析》课设程序   ")
    print("==================================================")

    # 1. 从 HDFS 读取数据 (路径预留，待你的数据生成脚本产出后上传至此)
    hdfs_input_path = "hdfs://localhost:9000/課設/input/user_behavior.csv"
    
    print(f"[INFO] 正在从 HDFS 读取原始购物行为数据: {hdfs_input_path}")
    
    # 读取并自动推断 Schema
    df = spark.read.csv(hdfs_input_path, header=True, inferSchema=True)
    df.cache() # 缓存数据提升多轮迭代效率

    # 2. 流量多维指标分析 (PV / UV)
    print("\n[分析项目 1] 平台整体流量指标统计...")
    traffic_stats = df.agg(
        count("user_id").alias("总访问量_PV"),
        countDistinct("user_id").alias("独立访客数_UV")
    )
    traffic_stats.show()

    # 3. 用户行为类型分布 (pv, cart, fav, buy)
    print("\n[分析项目 2] 用户行为类型分布情况...")
    behavior_distribution = df.groupBy("behavior_type") \
        .agg(count("user_id").alias("行为次数")) \
        .orderBy(desc("行为次数"))
    behavior_distribution.show()

    # 4. 热门商品类目 Top 10 (过滤出购买 buy 行为)
    print("\n[分析项目 3] 平台最受欢迎的商品类目 Top 10 (按真实购买量)...")
    top_categories = df.filter(col("behavior_type") == "buy") \
        .groupBy("category_id") \
        .agg(count("item_id").alias("购买件数")) \
        .orderBy(desc("购买件数"))
    top_categories.show(10)

    # 5. 漏斗转化率分析 (浏览 -> 加购/收藏 -> 购买)
    print("\n[分析项目 4] 购物漏斗转化率分析...")
    action_counts = df.groupBy("behavior_type").count().collect()
    action_map = {row['behavior_type']: row['count'] for row in action_counts}
    
    pv = action_map.get('pv', 0)
    cart = action_map.get('cart', 0)
    fav = action_map.get('fav', 0)
    buy = action_map.get('buy', 0)

    if pv > 0:
        print(f"  - 页面总浏览量 (PV): {pv}")
        print(f"  - 加购总次数 (Cart): {cart}  | 转化率: {round((cart/pv)*100, 2)}%")
        print(f"  - 收藏总次数 (Fav): {fav}   | 转化率: {round((fav/pv)*100, 2)}%")
        print(f"  - 最终购买数 (Buy): {buy}   | 整体购买转化率: {round((buy/pv)*100, 2)}%")
    else:
        print("[WARN] 暂无浏览行为数据，无法计算转化漏斗。")

    # 6. 将高价值分析结果持久化回 HDFS，方便后续 Hive 报表或可视化对接
    hdfs_output_path = "hdfs://localhost:9000/課設/output/top_categories_result"
    print(f"\n[INFO] 正在将热门类目分析结果保存回 HDFS: {hdfs_output_path}")
    top_categories.write.mode("overwrite").csv(hdfs_output_path, header=True)
    
    print("\n==================================================")
    print("               课设核心业务分析计算完成             ")
    print("==================================================")

if __name__ == "__main__":
    spark_session = create_spark_session()
    try:
        analyze_user_behavior(spark_session)
    finally:
        spark_session.stop()