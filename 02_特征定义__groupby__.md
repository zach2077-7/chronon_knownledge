# Chapter 2: 特征定义 (GroupBy)


在上一章 [数据源定义 (Source & Query)](01_数据源定义__source___query__.md) 中，我们学会了如何像大厨一样准备好制作特征所需的“食材”。我们定义了 `Source`，告诉 Chronon 去哪里采购数据，以及 `Query`，指导 Chronon 如何对原始数据进行初步的清洗和处理。

现在，食材已经备好，是时候开始真正的烹饪了！本章，我们将学习 Chronon 的核心构件：`GroupBy`。如果说 `Source` 是采购清单，那么 `GroupBy` 就是一份真正的“食谱”。它详细说明了如何将备好的食材（`Source`）制作成一道道美味的“菜肴”（即特征）。

### 核心问题：如何计算用户的聚合行为特征？

继续我们电商平台的例子。我们已经准备好了名为 `purchase_source` 的数据源，它包含了所有成功的用户购买记录，每条记录都有 `user_id` 和 `purchase_value`（单次购买金额）。

现在，产品经理和算法工程师希望得到一些更有价值的特征，用于推荐模型或用户分层，例如：
*   用户**历史总购买次数**是多少？
*   用户**最近7天**的总消费金额是多少？
*   用户**最近30天**的最大单笔消费金额是多少？

这些问题都有一个共同点：它们都需要**按用户分组** (`GROUP BY user_id`)，然后对该用户的一组行为数据进行**聚合计算**（如 `COUNT`, `SUM`, `MAX`）。

这正是 `GroupBy` 发挥作用的地方。它让我们能够清晰地定义这些聚合逻辑。

### 分解概念：`GroupBy` 的三大要素

`GroupBy` 就像一份食谱，主要由三个部分组成：

1.  **`sources` (食材来源)**：这份食谱需要用到哪些数据？这通常就是我们在上一章定义的 `Source` 对象。
2.  **`keys` (为谁烹饪)**：这道菜是为谁准备的？在我们的例子中，特征是围绕用户计算的，所以 `key` 就是 `user_id`。所有的数据都会按照这个 `key` 进行分组。
3.  **`aggregations` (烹饪步骤)**：具体如何烹饪？这里定义了详细的聚合操作，比如是求和 (`SUM`)、求平均 (`AVERAGE`)，还是计算最大值 (`MAX`)，以及是在多长的时间窗口（`windows`）内进行计算。

让我们一步步构建我们的“食谱”。

#### 1. `Aggregation`：定义具体的烹饪步骤

在定义整个 `GroupBy` 之前，我们先来学习如何定义单个“烹饪步骤”——`Aggregation`。

一个 `Aggregation` 对象定义了对**某一列**数据执行**何种操作**。

例如，要计算用户的总购买次数，我们可以对 `item_id` 列进行计数 (`COUNT`)。

```python
from ai.chronon.group_by import Aggregation, Operation

# 定义一个聚合：计算 item_id 的总数，即购买次数
# input_column 告诉 Chronon 要对哪一列进行操作
# operation 指定了具体的聚合方法
count_purchases = Aggregation(
    input_column="item_id",
    operation=Operation.COUNT
)
```
这段代码非常直观，它定义了一个名为 `count_purchases` 的聚合操作。

#### 引入时间窗口 `windows`

“最近7天的总消费”这样的特征需要时间窗口。我们可以在 `Aggregation` 中通过 `windows` 参数来指定。

`Window` 的定义很简单，只需要指定长度和时间单位（天 `DAYS` 或小时 `HOURS`）。

```python
from ai.chronon.group_by import Window, TimeUnit

# 定义两个时间窗口：7天和30天
seven_days = Window(7, TimeUnit.DAYS)
thirty_days = Window(30, TimeUnit.DAYS)

# 定义一个聚合：计算最近7天和30天内的总消费金额
sum_purchase_value_windowed = Aggregation(
    input_column="purchase_value",
    operation=Operation.SUM,
    windows=[seven_days, thirty_days]
)
```
在这里，我们对 `purchase_value` 列进行求和 (`SUM`)，并且指定了两个时间窗口。Chronon 会自动为我们计算出两个特征：一个是7天内的总和，另一个是30天内的总和。

#### 2. `GroupBy`：组合成完整的食谱

现在我们已经定义好了单独的聚合操作，是时候将它们与 `keys` 和 `sources` 组合起来，形成一个完整的 `GroupBy` 了。

我们将沿用上一章的 `purchase_source`，并使用 `user_id`作为分组的 `key`。

```python
# (接上一章的代码)
from ai.chronon.group_by import GroupBy
from ai.chronon import EventSource, Query

# --- 重温上一章的定义 ---
purchase_event_query = Query(
    selects={
        "user_id": "user_id",
        "item_id": "item_id",
        "purchase_value": "price * quantity"
    },
    wheres=["status = 'SUCCESS'"],
    time_column="purchase_ts"
)
purchase_source = EventSource(
    table="analytics.user_purchases",
    query=purchase_event_query
)
# -------------------------

# 将我们定义好的聚合操作组合起来
user_purchase_features = GroupBy(
    sources=[purchase_source],
    keys=["user_id"],
    aggregations=[
        # 特征1: 历史总购买次数
        Aggregation(input_column="item_id", operation=Operation.COUNT),
        # 特征2 & 3: 最近7天和30天的总消费
        Aggregation(
            input_column="purchase_value",
            operation=Operation.SUM,
            windows=[Window(7, TimeUnit.DAYS), Window(30, TimeUnit.DAYS)]
        ),
        # 特征4: 历史最大单笔消费
        Aggregation(input_column="purchase_value", operation=Operation.MAX)
    ],
    online=True,  # 标记为 True，表示这个特征组可以在线提供服务
    production=True, # 标记为 True，表示这是生产环境要使用的
    # ... 其他元数据配置
)
```
就是这么简单！我们通过 `GroupBy` 对象，像填写一份清单一样，清晰地描述了我们想要的特征。这份“食谱”不仅人类易于阅读和维护，Chronon 也能精确理解并执行。

### 工作原理：Chronon 如何执行这份“食谱”？

当你定义好 `GroupBy` 并触发一个离线计算任务时，Chronon 的 Spark 引擎会在幕后为你完成繁重的工作。

**第一步：数据准备与分组**

Chronon 首先会根据 `sources` 的定义，从 Hive 中读取并预处理数据，这部分我们在上一章已经了解了。然后，它会使用 Spark 的 `groupBy` 或 `keyBy` 操作，将所有数据行按照你指定的 `keys`（比如 `user_id`）进行分组。

**第二步：应用聚合逻辑**

对于每个 `user_id` 分组内的数据，Chronon 会应用你定义的 `aggregations`。

*   **对于无窗口的聚合** (如 `COUNT`, `MAX`)：它会遍历该用户的所有记录，并计算出最终值。
*   **对于有窗口的聚合** (如 `SUM` over 7 days)：它会基于每条记录的 `ts`（时间戳）列，只考虑指定时间窗口内的数据来进行计算。这个过程经过了高度优化，能够高效地处理大规模数据。

这个过程可以用一个简单的流程图来表示：

```mermaid
sequenceDiagram
    participant User as 用户 (Python 配置)
    participant Chronon as Chronon (Spark 任务)
    participant HiveInput as 输入数据 (Hive)
    participant HiveOutput as 输出特征表 (Hive)

    User->>Chronon: 定义 GroupBy 对象 (食谱)
    Chronon->>HiveInput: 1. 根据 Source 读取数据
    Chronon->>Chronon: 2. 按 'keys' (如 user_id) 对数据分组
    Chronon->>Chronon: 3. 对每个分组应用聚合 (Aggregations)
    Chronon->>HiveOutput: 4. 将计算结果写入新的特征表
```

最终，Chronon 会生成一张新的 Hive 表，其结构大致如下：

| user_id | item_id_count | purchase_value_sum_7d | purchase_value_sum_30d | purchase_value_max | ds (分区) |
| :--- | :--- | :--- | :--- | :--- |:--- |
| 1001 | 15 | 120.50 | 540.00 | 99.99 | 2023-01-01 |
| 1002 | 8 | 55.00 | 85.00 | 25.00 | 2023-01-01 |
| ... | ... | ... | ... | ... |... |

Chronon 会自动为生成的特征列命名，规则通常是 `{input_column}_{operation}_{window}`。

**第三步：深入代码**

这些复杂的分布式计算逻辑主要由 Chronon 的 Spark 模块实现。例如，在 `spark/src/main/scala/ai/chronon/spark/GroupBy.scala` 文件中，你可以找到实现这些计算的核心代码。

```scala
// 文件: spark/src/main/scala/ai/chronon/spark/GroupBy.scala

// 这个类封装了 GroupBy 的计算逻辑
class GroupBy(val aggregations: Seq[api.Aggregation],
              val keyColumns: Seq[String],
              val inputDf: DataFrame, ...) {

    // ...

    // 对于事件数据，计算时间窗口聚合
    def temporalEvents(queriesUnfilteredDf: DataFrame, ...): DataFrame = {
        // ...
        // 将输入数据按 key 进行分组
        val hopsRdd = hopsAggregate(minQueryTs, resolution)

        // 对查询数据也按 key 进行分组
        val queriesByHeadStarts = queriesDf.rdd
          .map { row => ... }
          .groupByKey()
          .mapValues { _.toArray.uniqSort(TimeTuple) }

        // 将分组后的数据进行 join 和聚合计算
        val outputRdd = queriesByHeadStarts
          .leftOuterJoin(headStartsWithIrs)
          .leftOuterJoin(eventsByHeadStart)
          .flatMap { ... } // 在这里应用聚合逻辑

        toDf(outputRdd, ...) // 转换成最终的 DataFrame
    }
}
```
尽管日常使用时你不需要接触 Scala 代码，但了解其背后原理能帮助你更好地理解：你的 Python 配置是如何被翻译成一个高效、可扩展的 Spark 作业，从而在海量数据上为你烹饪出所需的特征。

### 总结与展望

在这一章，我们掌握了 Chronon 最核心的特征定义工具——`GroupBy`。我们学会了：
*   **`GroupBy`** 是定义聚合特征的“食谱”。
*   它由三大要素构成：`sources` (数据来源)、`keys` (分组键) 和 `aggregations` (聚合规则)。
*   通过在 **`Aggregation`** 中使用 `windows`，我们可以轻松定义时间窗口特征。

通过 `GroupBy`，我们可以将复杂的特征逻辑用一种声明式、易于理解的方式表达出来。

现在，我们已经学会了如何制作单一一组相关的特征（比如所有关于用户购买行为的特征）。但是，一个机器学习模型通常需要来自不同方面的特征。例如，除了用户的购买历史，我们可能还需要用户的基本画像信息（如注册地、会员等级）和商品信息（如商品品类、价格）。

如何将这些来自不同 `GroupBy` 的特征“菜肴”组合成一桌丰盛的“大餐”呢？这就要用到 Chronon 的另一个强大功能了。

准备好了吗？让我们进入下一章：[特征集组合 (Join)](03_特征集组合__join__.md)。

---

Generated by [AI Codebase Knowledge Builder](https://github.com/The-Pocket/Tutorial-Codebase-Knowledge)