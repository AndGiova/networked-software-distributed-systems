package it.polimi.spark.eval26;

/*
 * Group 10
 * Members: Andrea Giovanelli
 *          Atiqi Osama
 *          Yessine Turki
 */

import org.apache.spark.sql.*;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.*;

public class NetworkAnalytics10 {

    public static void main(String[] args) throws Exception {
        SparkSession spark = SparkSession.builder()
                .config("spark.sql.shuffle.partitions", "4")
                .master("local[4]")
                .appName("NetworkAnalytics")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");

        // Load static datasets
        Dataset<Row> links = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("files/input/links.csv");
        // Origin, Destination

        Dataset<Row> stations = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                .csv("files/input/stations.csv");
        // StationID, Line

        // Streaming source: entriesStream
        Dataset<Row> entriesStream = spark.readStream()
                .format("rate")
                .option("rowsPerSecond", 5)
                .load();

        // Map the "value" counter to station IDs and numbers of passengers
        entriesStream = entriesStream
                .select(
                        col("timestamp"),
                        when(col("value").mod(10).lt(3), lit("S02"))
                                .when(col("value").mod(10).equalTo(3), lit("S03"))
                                .when(col("value").mod(10).equalTo(4), lit("S06"))
                                .when(col("value").mod(10).equalTo(5), lit("S09"))
                                .when(col("value").mod(10).equalTo(6), lit("S10"))
                                .when(col("value").mod(10).equalTo(7), lit("S12"))
                                .when(col("value").mod(10).equalTo(8), lit("S16"))
                                .otherwise(lit("S19"))
                                .alias("StationID"),
                        (col("value").mod(5).plus(1)).alias("Passengers")       // 1-5 passengers
                );

        // Source station for the computation of the hops
        final String source = "S00";

        // ==========================================
        // Q1: Hops from the source station
        // ==========================================

        Dataset<Row> hops = links
                .filter(col("Origin").equalTo(source))
                .select(col("Origin").as("StationID"))
                .distinct()
                .withColumn("hops", lit(0));

//        links.cache();    it's correct in theory but in practise it generates an OutOfMemory error

        int numHops = 0;
        long newStationsCount = 1;

        while (newStationsCount > 0) {
            Dataset<Row> frontier = hops.filter(col("hops").equalTo(numHops));
            Dataset<Row> candidates = frontier.as("f")
                    .join(links.as("l"), col("f.StationID").equalTo(col("l.Origin")))
                    .select(col("l.Destination").as("StationID"))
                    .distinct();
            Dataset<Row> newStations = candidates
                    .join(hops, candidates.col("StationID").equalTo(hops.col("StationID")), "left_anti")
                    .withColumn("hops", lit(numHops + 1))
                    .cache();

            newStationsCount = newStations.count();

            if (newStationsCount > 0) {
                hops = hops.union(newStations).cache();
                numHops++;
            }
        }

        hops.show();

        // ==========================================
        // Q2: Total and unreachable stations per line
        // ==========================================

        Dataset<Row> lineStats = stations
                .join(hops, "StationID", "left_outer")
                .groupBy("Line")
                .agg(
                        count("StationID").as("totalStations"),
                        count(when(col("hops").isNull(), 1)).as("unreachableStations")
                );

        lineStats.show();

        // ==========================================
        // Q3: Streaming window for hop distances
        // ==========================================

        Dataset<Row> windowed = entriesStream
                .withWatermark("timestamp", "30 seconds")
                .join(hops, "StationID")
                .groupBy(
                        window(col("timestamp"), "20 seconds", "5 seconds"),
                        col("hops")
                )
                .agg(sum("Passengers").as("passengers"));

        // ==========================================
        // Q4: Average passengers per station
        // ==========================================

        Dataset<Row> stationsPerHop = hops
                .groupBy("hops")
                .agg(count("StationID").as("numStations"))
                .cache();

        Dataset<Row> avgPassengers = windowed
                .join(stationsPerHop, "hops")
                .withColumn("avgPassengers", col("passengers").divide(col("numStations")));

        windowed.writeStream()
                .outputMode("update")
                .format("console")
                .option("truncate", "false")
                .start();

        avgPassengers.writeStream()
                .outputMode("update")
                .format("console")
                .option("truncate", "false")
                .start();

        spark.streams().awaitAnyTermination();
    }
}
