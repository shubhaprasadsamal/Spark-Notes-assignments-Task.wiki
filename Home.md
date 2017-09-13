Itversity:

Local data in Itversity - /home/shubhaprasadsamal/data

HDFS data in itversity - /user/shubhaprasadsamal/data/wordcount/wordcount.txt

eez4Fohz ah(chohtokaev2ushahlaes
eez4Fohz ah(chohtokaev2ushahlaes
www.bigdata-labs.com
https://github.com/dgadiraju/data
gw01.itversity.com:8080 

Sqoop: $ mysql -u retail_dba -h nn01.itversity.com -p
Testing Scoop connectivity: $ sqoop eval - -connect “jdbc:mysql://nn01.itversity.com:3306/retail_db” \
					> - -username retail_dba \
					> - -password itversity \
					> - -query “Select count(1) from orders”;

Spark: $ spark -shell


- Identify unique project issues under the RFP 
- Identification and seggregation of potential test cases
- Timeline and $ value Estimation
- Format & Proposal Timelines
- Presentation Preparation
- Periodic updates to leadership team


- Estimation Approach
- Identification of potential test cases
- Segregating test cases into Modular

- F5067346CA - MS Office Pro Code CFJT2-NT766-37QVJ-PRG7W-2GYVH

Spark step in IntelliJ:

Scala-Build.sbt:

        name := "wlabs"


	version := "1.0"


	scalaVersion := "2.11.8"


	libraryDependencies += "mysql" % "mysql-connector-java" % "5.1.36"


	libraryDependencies += "com.typesafe" % "config" % "1.3.1"


	libraryDependencies += "org.apache.spark" % "spark-core_2.10" % "1.6.2"

scala-application.properties

        dev.host = nn01.itversity.com
	dev.port = 3306
	dev.db = hr
	dev.user = hr_ro
	dev.pw = itversity

### Orders & Order_Items Problem:

To lunch Scala from you Local:

 -Go to projects under where IdeaProjects

> cd /IdeaProjects/ScalaLab

> sbt console

Spark:

import org.apache.spark.SparkConf
import org.apache.spark.SparkContext


val conf = new org.apache.spark.SparkConf().setAppName("Test").setMaster("local")
val sc = new org.apache.spark.SparkContext(conf)

val orders = sc.textFile("/Users/hadoop/Desktop/data-master/retail_db/orders")
val ordersFilter = orders.filter(rec => rec.split(",")(3) == "CLOSED" || rec.split(",")(3) == "COMPLETE")             
val ordersMap = ordersFilter.map(rec => (rec.split(“,”)(0).toInt,rec.split(",")(1)))

val order_items = sc.textFile("/Users/hadoop/Desktop/data-master/retail_db/order_items")
val order_itemsMap = order_items.map(rec => (rec.split(“,”)(1).toInt,rec.split(“,”)(4).toDouble))

val orderJoin = ordersMap.join(order_itemsMap)

val orderJoinMap = orderJoin.map(rec => rec._2)

### *** Find the total revenue per day:

val orderJoinMapRBK = orderJoinMap.reduceByKey(_+_)
val orderJoinMapRBKTab= orderJoinMapRBK.map(rec => (rec._1+'|'+rec._2)) <- O/P as Tab delimeted

val orderJoinMapGBK = orderJoinMap.groupByKey().map(rec => (rec._1,rec._2.sum))

### *** Find total revenue and total order per day:

val orders = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/orders")

val ordersFilter = orders.filter(rec => rec.split(",")(3) == "CLOSED" || rec.split(",")(3) == "COMPLETE") 
val ordersMap = ordersFilter.map(rec => (rec.split(",")(0).toInt,rec.split(",")(1)))


val order_items = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/order_items")

val order_itemsMap = order_items.map(rec => (rec.split(",")(1).toInt,rec.split(",")(4).toDouble))

val orderJoin = ordersMap.join(order_itemsMap)

val orderJoinMap = orderJoin.map(rec => rec._2)

val orderJoinMapABK = orderJoinMap.aggregateByKey((0.0,0))((agg,val) => (agg._1+val,agg._2+1),(Red1,Red2) => (Red1._1+Red2._1,Red1._2+Red2._2)) - Erroring Out

*** Write the same program using aggregateByKey
*** Write the same program using IntellijIdea


09/01/2017 - Class 10

Create New file:

	CAT:
		
		cat>word count.txt
		copy the text
		Press [Enter]
		Press [Ctrl] - [D] - To come out from the editor
	
	vi Editor:

		:
		q!

Couple of Map transformation:

Scala> ”BLACK|SPADE|2".split("\\|")
res5: Array[String] = Array(BLACK, SPADE, 2)

Scala> "BLACK-SPADE-2".split("-")
res8: Array[String] = Array(BLACK, SPADE, 2)

Scala> "BLACK SPADE 2".split(“\t”)
res8: Array[String] = Array(BLACK, SPADE, 2)

RDD map - first element starts with 0

### Cards Programing:

> cd /IdeaProjects/ScalaLab

> sbt console

> import org.apache.spark.SparkConf
> import org.apache.spark.SparkContext

> val conf = new org.apache.spark.SparkConf().setAppName("card").setMaster("local")
> val sc = new org.apache.spark.SparkContext(conf)

> val cards = sc.textFile("/Users/hadoop/desktop/data-master/cards/deckofcards.txt")
> val cardsMap = cards.map(rec => (rec.split("\\|")(1),1))
> val cardsMapRBK = cardsMap.reduceByKey((a,b)=>a+b)

### Tab delimited###

>val cardsMapGBKSum = cardsMapGBK.map(rec => (rec._1+'|'+rec._2.sum))
val cardsMapGBKSum = cardsMapGBK.map(rec => (rec._1+'\t'+rec._2.sum))

09/10:

### Sorting ###

val products = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/products")

val productsFilter = products.filter(rec => rec.split(",")(4) != "")

val productsFilterMap = productsFilter.map(rec => rec.split(",")(4).toFloat).first()

val productsFilterMap = productsFilter.map(rec => rec.split(",")(4).toFloat).top(1)

val productsFilterMap = productsFilter.map(rec => (rec.split(",")(4).toFloat,rec)).sortByKey().take(5).foreach(println) - Default Ascending Order

val productsFilterMap = productsFilter.map(rec => (rec.split(",")(4).toFloat,rec)).sortByKey(false).take(5).foreach(println) - Descending Order

val productsFilterMap = productsFilter.map(rec => (rec.split(",")(4).toFloat,rec)).sortByKey(false).map(a => a._1 + " " + a._2).take(1).foreach(println)

val productsFilterMap = productsFilter.map(rec => (rec.split(",")(4).toFloat,rec)).sortByKey(false).map(a => a._1 + "|" + a._2).take(1).foreach(println)

### TakeOrder()

productsFilter.takeOrdered(5)(Ordering[Float].on(k => k.split(",")(4).toFloat)).foreach(println)

productsFilter.takeOrdered(5)(Ordering[Float].on(k => -k.split(",")(4).toFloat)).foreach(println)

### Product - Category Problem:

Display all record by Product category ID and Price:

Descending order of Product Category ID and ascending order of Price:

val productsFilterMap = productsFilter.map(r => ((r.split(",")(1).toInt,r.split(",")(4).toFloat),r))

productsFilterMap.sortByKey(false).take(10).foreach(println)

Ascending order of Product Category ID and descending order of Price: 

val productsFilterMap = productsFilter.map(r => ((r.split(",")(1).toInt,-r.split(",")(4).toFloat),r))

productsFilterMap.sortByKey().take(10).foreach(println) --- Think again

### Get top 5 Product for each Category:

val products = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/products")

val productsFilter = products.filter(rec => rec.split(",")(4) != "")

*** val productsFilterMap = productsFilter.map(rec => (rec.split(",")(1).toInt,rec))

*** val joinRDD = productsFilterMap.join(categoryMap)

*** val joinRDDMap = joinRDD.map(rec => (rec._2._2,rec._2._1))

*** val joinRDDMapGBK = joinRDDMap.groupByKey()

### Scala API:

*** l.sortBy(k => k.split(",")(4))

*** def topNProducts(rec: (String, Iterable[String]),topN: Int): Iterable[(String,String)] = {
     | rec._2.toList.sortBy(k => k.split(",")(4).toFloat).take(topN).map(r => (rec._1,r))}

*** val joinRDDMapGBKflatMap = joinRDDMapGBK.flatMap(rec => topNProducts(rec,4))



val productsFilterMap = productsFilter.map(rec => (rec.split(",")(1).toInt,rec.split(",")(4).toFloat,rec.split(",")(2)))

// val productsFilterMap = productsFilter.map(rec => ((rec.split(",")(1).toInt,rec.split(",")(4).toFloat),rec))

// val productsFilterMap = productsFilter.map(rec => ((rec.split(",")(1).toInt,rec.split(",")(4).toFloat),rec))

//val productsFilterMap = productsFilter.map(rec => ((rec.split(",")(1).toInt,-rec.split(",")(4).toFloat),rec)).sortByKey()

//productsFilterMap.take(5).foreach(println)
// val productsFilterMap2 = productsFilterMap.map(rec => (rec._1._1,rec._2))

val category = sc.textFile("file:///home/shubhaprasadsamal/data/retail_db/categories")

val categoryMap = category.map(rec => (rec.split(",")(0).toInt,rec.split(",")(2)))

val joinRDD = categoryMap.join(productsFilterMap2)

// val joinRDD = productsFilterMap2.join(categoryMap)










