# Chapter 3: 特征集组合 (Join)


在前一章 [特征定义 (GroupBy)](02_特征定义__groupby__.md) 中，我们学会了如何像大厨一样，根据“食谱”(`GroupBy`) 将准备好的“食材”(`Source`) 烹饪成一道道独立的“菜肴”（特征集）。例如，我们制作了一道名为 `user_purchase_features` 的大菜，其中包含了用户购买行为的各种特征。

然而，一个强大的机器学习模型，就像一桌丰盛的宴席，光有一道菜是远远不够的。模型通常需要来自不同维度的特征才能做出准确的判断。除了用户的购买历史，我们可能还需要用户的基本画像（如年龄、城市）和他们正在浏览的商品信息（如品类、价格）。

那么，我们如何将这些来自不同“厨房”（不同 `GroupBy`）的菜肴，优雅地组合在一起，为我们的模型“客人”呈上一桌完整的、营养均衡的“大餐”呢？

这就是本章的主角——`Join` (特征集组合) 的使命。`Join` 负责将多个独立的特征集 (`GroupBy`) 组合成一个完整的特征向量，为模型训练和在线预测做好最终准备。

### 核心问题：如何为特定场景构建完整的特征视图？

想象一下，我们正在为电商平台的商品详情页构建一个“猜你喜欢”的推荐模型。当用户 `1001` 在 `2023-01-15` 这一天浏览商品 `8a2d` 时，我们需要为模型提供一个关于此刻“用户-商品”交互的完整快照。

这个快照需要包含：
1.  **查询上下文 (Left Source)**：谁 (`user_id: 1001`) 在什么时间 (`ts`) 查看了什么 (`item_id: 8a2d`)。这是我们准备特征的“主桌”和“客人”。
2.  **用户历史行为特征 (Right Part 1)**：关于用户 `1001` 的历史购买特征，例如“最近7天消费总额”。这道菜来自我们上一章定义的 `user_purchase_features`。
3.  **用户画像特征 (Right Part 2)**：关于用户 `1001` 的静态信息，例如“用户所在城市”。这需要一个新的 `GroupBy` 来定义。

`Join` 的作用就是将这三部分信息精确地拼接在一起，形成一行宽表数据，供模型使用。

### 分解概念：`Join` 的宴席三要素

`Join` 的设计就像是在策划一场宴席，它主要由三个核心部分组成：

1.  **`left` (左表/主桌)**：定义了这场宴席的“客人名单和时间”。它是一个 `Source`，确定了我们为谁（`keys`）、在什么时间点（`time_column`）构建特征。在我们的例子中，左表就是用户的商品浏览日志。
2.  **`right_parts` (右表/菜单)**：定义了要为客人准备的“菜肴列表”。这是一个 `JoinPart` 的列表，每个 `JoinPart` 都包裹着一个我们之前定义好的 `GroupBy` (特征集)。
3.  **`key_mapping` (键映射/座位安排)**：定义了如何将“菜肴”精确地送到对应的“客人”面前。它告诉 Chronon 左表的哪个键对应右表 (`GroupBy`) 的哪个键。例如，左表的 `user_id` 应该匹配 `user_purchase_features` 的 `user_id`。

让我们一步步来准备这场“特征盛宴”。

#### 1. 准备另一道菜：用户画像特征 `GroupBy`

除了上一章的用户购买特征，我们还需要用户的画像信息。假设我们有一个 Hive 表 `analytics.user_profiles` 存储着这些信息。

| user_id | city | registration_ds |
| :--- | :--- | :--- |
| 1001 | '北京' | 2022-05-10 |
| 1002 | '上海' | 2022-08-20 |

这是一个典型的实体表（会更新），我们为它创建一个简单的 `GroupBy` 来提取 `city` 特征。

```python
from ai.chronon import GroupBy, EntitySource, Query

# 实体源通常没有复杂的转换，直接选择需要的列
user_profile_source = EntitySource(
    table="analytics.user_profiles",
    query=Query(
        selects={
            "user_id": "user_id",
            "city": "city"
        }
    )
)

# 这个 GroupBy 很简单，没有聚合操作，只是按 user_id 提取最新的 city
user_profile_features = GroupBy(
    sources=[user_profile_source],
    keys=["user_id"],
    online=True
)
```
好了，我们的第二道“菜”——`user_profile_features` 已经准备就绪。

#### 2. `JoinPart`：为菜肴打包

`JoinPart` 就像是菜肴的服务说明。它将一个 `GroupBy` 打包起来，并可以附加一些额外信息，比如 `prefix`（特征名前缀），以防多个 `JoinPart` 中出现同名字段。

```python
from ai.chronon.join import JoinPart

# (user_purchase_features 来自上一章的定义)
# 为我们的两道“菜”分别创建服务说明
user_purchases_part = JoinPart(
    group_by=user_purchase_features
)

user_profile_part = JoinPart(
    group_by=user_profile_features
)
```
这里我们只是简单地将 `GroupBy` 放入 `JoinPart`。如果左表和 `GroupBy` 的键名不同，我们还可以使用 `key_mapping` 参数来指定映射关系，例如 `key_mapping={"viewer_id": "user_id"}`。

#### 3. `Join`：正式开席！

现在，客人名单（`left`）、菜单（`right_parts`）都已备齐，我们可以正式定义我们的 `Join` 了。我们的“客人名单”是用户的商品浏览事件表 `analytics.item_views`。

```python
from ai.chronon.join import Join
from ai.chronon import EventSource, Query

# 1. 定义我们的 "左表" (客人名单)
item_view_source = EventSource(
    table="analytics.item_views",
    query=Query(
        selects={
            "user_id": "user_id",
            "item_id": "item_id"
        },
        time_column="view_ts"
    )
)

# 2. 组合成一个完整的 Join
recommendation_feature_join = Join(
    left=item_view_source,
    right_parts=[
        user_purchases_part, # 菜单第一项：用户购买特征
        user_profile_part    # 菜单第二项：用户画像特征
    ],
    online=True,
    production=True,
    # ... 其他元数据配置
)
```
这段代码清晰地描述了我们的意图：
- 以 `item_view_source` 中的每一次浏览事件作为基础（`left`）。
- 为事件中的 `user_id`，去关联（`join`）该用户的购买历史特征和画像特征（`right_parts`）。

最终，当我们运行这个 `Join` 的离线回填任务时，Chronon 会生成一张新的 Hive 表，它看起来就像这样：

| user_id | item_id | view_ts | `user_purchase_features_...` | `user_profile_features_city` | ds |
| :--- | :--- | :--- |:--- |:--- |:--- |
| 1001 | 8a2d | 1673740800000 | ... (各种购买特征) ... | '北京' | 2023-01-15 |
| 1002 | 3b7f | 1673744400000 | ... (各种购买特征) ... | '上海' | 2023-01-15 |
| ... | ... | ... |... |... |... |

这张表就是我们可以直接用来训练模型的完美数据集！

### 工作原理：Chronon 如何操办这场“宴席”？

当你定义好 `Join` 并触发一个离线计算任务时，Chronon 的 Spark 引擎会在幕后为你完成所有繁重的数据关联工作。

**第一步：准备主桌**

Chronon 首先会根据 `left` 源的定义，读取并准备好基础数据。这就像是按照客人名单和时间安排好座位。

**第二步：上菜（特征查找）**

对于 `left` 表中的每一行数据（例如，用户 `1001` 在 `view_ts` 时间点的浏览行为），Chronon 会：
- 拿着 `user_id=1001` 和时间戳 `view_ts`，去查询 `user_purchase_features` 特征表，找到在 `view_ts` 时刻之前计算好的、时间点正确的特征值。这保证了没有未来数据泄露。
- 拿着 `user_id=1001`，去查询 `user_profile_features` 特征表，找到该用户的最新画像信息。

**第三步：拼接成席**

最后，Chronon 会将从 `left` 表的列和从所有 `right_parts` 中查找到的特征列拼接（`LEFT JOIN`）在一起，形成一个完整的宽表行。

这个过程可以用一个简单的时序图来表示：

```mermaid
sequenceDiagram
    participant User as 用户 (Python 配置)
    participant Chronon as Chronon (Spark 任务)
    participant LeftSource as 左表 (e.g., item_views)
    participant GroupBy1 as 特征表1 (e.g., user_purchases)
    participant GroupBy2 as 特征表2 (e.g., user_profiles)
    participant OutputTable as 最终特征集 (Hive)

    User->>Chronon: 定义 Join 对象
    Chronon->>LeftSource: 1. 读取左表数据 (在指定时间范围内)
    Chronon->>GroupBy1: 2. 根据左表的时间和键, 查找特征1
    Chronon->>GroupBy2: 3. 根据左表的时间和键, 查找特征2
    Chronon->>Chronon: 4. 将左表与所有特征进行拼接 (Join)
    Chronon->>OutputTable: 5. 将完整的特征向量写入新表
```

**深入代码**

这个分布式数据拼接的核心逻辑位于 Chronon 的 Spark 模块中。例如，在 `spark/src/main/scala/ai/chronon/spark/Join.scala` 文件里，你可以找到相关的实现代码。

```scala
// 文件: spark/src/main/scala/ai/chronon/spark/Join.scala

class Join(joinConf: api.Join, ...) {

    // ...

    override def computeRange(leftDf: DataFrame, ...): Option[DataFrame] = {
        // ... (省略了 bootstrap 和准备步骤)

        // 核心逻辑：遍历 right_parts 并与左表进行 join
        val joinedDf = rightResults
            .foldLeft(bootstrapDf) { case (partialDf, (rightPart, rightDf)) =>
                // joinWithLeft 是一个辅助函数，执行 Spark DataFrame 的 join 操作
                joinWithLeft(partialDf, rightDf, rightPart) 
            }
            // ... (省略了后续处理)
        
        // ...
    }
}
```
可以看到，代码的核心思想是通过一个 `foldLeft` 操作，迭代地将每个 `right_part` 的数据 (`rightDf`) 与已经部分连接好的数据 (`partialDf`) 进行合并。你的 Python 配置最终被翻译成了这样高效的分布式计算任务。

同样，对于在线服务，`online/src/main/scala/ai/chronon/online/fetcher/Fetcher.scala` 中的 `fetchJoin` 方法也遵循类似逻辑：它解析 `Join` 配置，并行地从 KV 存储中获取每个 `JoinPart` 的特征，然后在内存中将它们组合起来，快速返回给调用方。

### 总结与展望

在这一章，我们学习了如何使用 `Join` 来“组装”特征。关键知识点回顾：
*   **`Join`** 是特征工程的最后一步，它将来自不同 `GroupBy` 的特征集组合成一个完整的特征向量。
*   它由 **`left`** (为谁、何时构建特征) 和 **`right_parts`** (需要哪些特征) 两大核心部分组成。
*   **`JoinPart`** 是一个包装器，用于在 `Join` 中指定要使用的 `GroupBy` 及其相关配置。

通过 `Join`，我们不仅为离线模型训练生成了完美的宽表数据，还同时为在线预测定义了特征获取的蓝图。一次定义，批流两用。

到目前为止，我们已经学习了数据定义 (`Source`)、特征计算 (`GroupBy`) 和特征组合 (`Join`)。我们的特征蓝图（Python 代码）已经基本画好了。但是，这些 Python 文件本身还只是普通的文本文件。我们如何让 Chronon 系统理解、验证并执行它们呢？

这就需要“编译”这个步骤了。在下一章，我们将学习如何将我们的 Python 配置编译成 Chronon 平台可以识别和执行的内部格式。

准备好了吗？让我们进入下一章：[配置编译](04_配置编译_.md)。

---

Generated by [AI Codebase Knowledge Builder](https://github.com/The-Pocket/Tutorial-Codebase-Knowledge)