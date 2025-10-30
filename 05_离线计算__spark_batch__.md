# Chapter 5: 离线计算 (Spark Batch)


在前一章 [配置编译](04_配置编译_.md) 中，我们扮演了“行政总厨助理”的角色，成功地将我们用 Python 编写的“手稿菜谱”转换成了厨房后端系统可以理解的、标准化的 JSON “电子订单”。我们的 `compiled/` 文件夹里现在已经万事俱备。

现在，电子订单已经下达，是时候让我们的“中央厨房”开足马力，真正开始大规模的烹饪了！这个中央厨房，就是 Chronon 的离线计算引擎，它通常由强大的 Apache Spark 驱动。

本章，我们将学习如何启动这个引擎，让它根据我们的配置，处理海量的历史数据，并为我们烹饪出可用于模型训练的丰盛“特征大餐”。

### 核心问题：如何让 Chronon 为我们计算历史特征？

我们已经定义好了 `recommendation_feature_join.v1` 这个特征集，它描述了为推荐模型所需的、包含用户行为和画像的完整特征视图。现在，我们需要为过去一个月（比如，2023年1月1日到1月31日）的所有用户浏览行为，都计算出对应的特征。

这个任务有几个特点：
*   **数据量大**：可能涉及数十亿甚至上百亿条历史浏览记录。
*   **计算密集**：需要进行大量的聚合和关联操作。
*   **对延迟不敏感**：这个过程是为了准备模型训练数据，通常可以容忍几小时甚至更长的运行时间。

这正是“批处理 (Batch Processing)”的典型场景。我们需要一个工具，来告诉 Chronon：“请启动一个强大的 Spark 作业，读取 `recommendation_feature_join.v1` 这个配置，并计算出直到 `2023-01-31` 的所有历史特征。”

这个工具，就是 Chronon 提供的 `run.py` 命令行脚本。

### 分解概念：`run.py` 你的厨房启动按钮

`run.py` 是你与 Chronon 离线计算引擎交互的主要入口。把它想象成中央厨房的总开关或启动按钮。通过向这个脚本传递不同的参数，你可以精确地指挥 Chronon 执行各种离线任务。

对于离线计算，最重要的三个参数是：

1.  **`--conf` (指定菜谱)**：告诉 Chronon 要执行哪个“电子订单”。**注意**，这里指向的是我们在上一章生成的 `compiled/` 目录下的 JSON 文件，而不是原始的 `.py` 文件。
2.  **`--mode` (指定模式)**：告诉厨房要做什么。最常用的模式是 `backfill`（回填），意思就是计算并填充历史特征数据。
3.  **`--end-date` 或 `--ds` (指定截止日期)**：告诉厨房菜肴需要准备到哪一天。Chronon 会计算从配置中定义的最早日期开始，一直到这个指定日期为止的所有数据。

#### 动手实践：启动一个特征回填任务

让我们来为我们的推荐模型特征集 `recommendation_feature_join.v1` 启动一个回填任务，计算截至2023年1月31日的所有特征。

在你的终端中，进入 Chronon 配置仓库的根目录，然后运行以下命令：

```bash
python chronon/repo/run.py \
    --conf=joins/my_team/recommendation_feature_join.v1 \
    --mode=backfill \
    --end-date=2023-01-31
```
这个命令非常直白，它清晰地表达了我们的意图：“请为 `recommendation_feature_join.v1` 这个 `Join` 配置，以 `backfill` 模式，计算到 `2023-01-31` 的所有数据。”

#### 发生了什么？

当你按下回车键后，一场数据盛宴的准备工作就在幕后轰轰烈烈地展开了：
1.  `run.py` 脚本被执行。
2.  它解析你传入的参数。
3.  它构建一个 `spark-submit` 命令，将 Chronon 的核心计算逻辑（一个JAR包）和你的配置文件路径，一起提交到你的 Spark 集群（或在本地启动一个 Spark 实例）。
4.  Spark 作业启动，读取 `compiled/joins/my_team/recommendation_feature_join.v1` 文件。
5.  根据配置中的定义，它会：
    *   读取 `Join` 的左表 `analytics.item_views` 在 `2023-01-31` 及之前的数据。
    *   读取并计算 `user_purchase_features` 和 `user_profile_features` 这两个 `GroupBy` 的特征。
    *   执行时间点准确的（point-in-time correct）连接操作。
6.  最终，它将计算出的完整特征宽表，写入到你在 `Join` 中定义的输出 Hive 表中（例如 `my_team.recommendation_features`），并按天进行分区。

任务成功结束后，你就可以在 Hive 中查询这张新鲜出炉的特征表，它已经为你的模型训练师准备好了完美的训练数据。

### 工作原理：深入 Chronon 的“中央厨房”

让我们通过一个流程图和一些代码片段，来更深入地了解当你按下“启动”按钮后，Chronon 在幕后都做了些什么。

**第一步：从命令行到 Spark 作业**

`run.py` 脚本是一个 Python 程序，它的主要职责是作为一个“调度员”，将你的请求翻译成底层的 `spark-submit` 命令。

```mermaid
sequenceDiagram
    participant User as 用户 (命令行)
    participant RunPy as run.py 脚本
    participant SparkSubmit as spark-submit
    participant ChrononDriver as Chronon Spark 驱动程序
    participant Hive as Hive 数据仓库

    User->>RunPy: 执行 backfill 命令 (带 --conf 和 --end-date)
    RunPy->>SparkSubmit: 1. 构造并执行 spark-submit 命令
    SparkSubmit->>ChrononDriver: 2. 在集群上启动 Spark 作业
    ChrononDriver->>Hive: 3. 读取 compiled/.../*.v1 配置文件
    ChrononDriver->>Hive: 4. 根据配置读取源数据表
    ChrononDriver->>ChrononDriver: 5. 执行特征计算 (Joins/GroupBys)
    ChrononDriver->>Hive: 6. 将结果写入目标特征表
```
这个流程清晰地展示了你的简单命令是如何驱动一个复杂的分布式计算任务的。

**第二步：深入代码**

1.  **`run.py`：命令解析器**

   在 `python/src/ai/chronon/repo/run.py` 文件中，`main` 函数使用了 `click` 库来解析命令行参数。它会根据 `--mode` 和 `--conf` 的类型，决定要调用哪个后端逻辑。

   ```python
   # 文件: python/src/ai/chronon/repo/run.py

   @click.command(...)
   @click.option("--conf", required=True, ...)
   @click.option("--mode", ..., default="backfill")
   @click.option("--end-date", ...)
   @click.pass_context
   def main(ctx, conf, mode, end_date, ...):
       # ... 参数解析和环境设置 ...

       # 根据云提供商（或其他配置）选择一个 Runner
       # Runner 负责构造和执行最终的 spark-submit 命令
       runner = Runner(ctx.params, ...)
       runner.run()
   ```
   这个脚本的核心作用是“传话”，它本身不执行任何 Spark 计算。

2.  **`Driver.scala`：Spark 作业的真正入口**

   `run.py` 最终会启动一个 Scala 编写的 Spark 应用程序。这个应用程序的入口点是 `spark/src/main/scala/ai/chronon/spark/Driver.scala`。

   在这个文件里，`main` 函数会解析传入的参数（由 `run.py` 传递过来），并根据 `--conf-type`（由文件名推断得出，如 `joins` 或 `group_bys`）来决定执行哪个计算逻辑。

   ```scala
   // 文件: spark/src/main/scala/ai/chronon/spark/Driver.scala

   object Driver {
     def main(baseArgs: Array[String]): Unit = {
       val args = new Args(baseArgs)
       args.subcommand match {
         case Some(x) =>
           x match {
             // 如果模式是 join backfill，则执行这里的逻辑
             case args.JoinBackFillArgs => JoinBackfill.run(args.JoinBackFillArgs)
             // 如果模式是 group-by-backfill，则执行这里的逻辑
             case args.GroupByBackfillArgs => GroupByBackfill.run(args.GroupByBackfillArgs)
             // ... 其他模式的处理 ...
           }
         // ...
       }
     }
   }
   ```

3.  **`Join.scala` & `GroupBy.scala`：核心计算逻辑**

   最终，`Driver.scala` 会调用我们在前面章节中已经熟悉的 `Join.scala` 或 `GroupBy.scala` 中的类来执行实际的计算。

   例如，`JoinBackfill.run` 方法会创建一个 `Join` 类的实例，并调用它的 `computeJoin` 方法。

   ```scala
   // 文件: spark/src/main/scala/ai/chronon/spark/Driver.scala
   object JoinBackfill {
       def run(args: Args): Unit = {
           // ...
           val join = new Join(
               args.joinConf,
               args.endDate(),
               tableUtils,
               // ...
           )
           // 调用核心计算方法
           val df = join.computeJoin(args.stepDays.toOption, args.startPartitionOverride.toOption)
           // ...
       }
   }
   ```
   而 `computeJoin` 方法内部，正如我们在 [特征集组合 (Join)](03_特征集组合__join__.md) 中所探讨的，会执行一系列的 Spark DataFrame 操作来读取数据、进行连接和计算，最终将结果保存下来。

通过这种分层设计，Chronon 将用户友好的命令行界面与底层强大而复杂的分布式计算引擎优雅地分离开来。

### 总结与展望

在这一章，我们学习了如何启动 Chronon 的离线计算引擎来为我们生产特征：

*   我们了解到 `run.py` 脚本是执行离线任务的“启动按钮”。
*   掌握了三个核心参数：`--conf` (指向编译后的JSON文件)、`--mode=backfill` (执行回填) 和 `--end-date` (计算截止日期)。
*   我们明白了运行这个命令会触发一个强大的 Spark 作业，它会读取我们的配置，处理海量历史数据，并最终将特征写入 Hive 表。

至此，我们已经完整地走完了 Chronon 离线特征工程的全流程：从定义数据源，到计算聚合特征，再到组合特征集，最后编译并执行计算，成功地为模型训练准备好了数据。

但是，机器学习的生命周期不仅仅是离线训练。当模型部署到线上提供实时预测服务时，它同样需要特征。我们不可能每次都运行一个数小时的 Spark 作业来获取一个用户的实时特征。我们需要一种低延迟、高并发的方式来提供特征。

那么，Chronon 是如何解决这个问题的呢？它如何保证在线提供的特征与我们离线训练时使用的特征是一致的呢？这就是我们下一章将要探讨的激动人心的话题：流式计算。

准备好进入实时数据的世界了吗？让我们开启下一章：[流式计算 (Flink Streaming)](06_流式计算__flink_streaming__.md)。

---

Generated by [AI Codebase Knowledge Builder](https://github.com/The-Pocket/Tutorial-Codebase-Knowledge)