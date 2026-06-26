/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.sysds.test.functions.io.parquet;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.sysds.common.Types.ValueType;
import org.apache.sysds.conf.ConfigurationManager;
import org.apache.sysds.runtime.frame.data.FrameBlock;
import org.apache.sysds.runtime.io.FrameReaderParquet;
import org.apache.sysds.runtime.io.FrameWriterParquet;
import org.apache.sysds.runtime.io.FrameWriterParquet.DictEncoding;
import org.apache.sysds.runtime.io.FrameWriterParquetLegacy;
import org.junit.After;
import org.junit.Assume;

/**
 * Parquet writer benchmark using real-world datasets (TPC-H lineitem and NYC Yellow Taxi).
 * Writes results to temp/benchmark_results.csv for plotting.
 *
 * The benchmark methods are disabled by default; uncomment to run manually.
 * If a dataset is not present inside the temp dir the corresponding test is skipped with instructions.
 *
 * The default maxRows=2_000_000, to study row-group
 * size properly, run on a machine with enough heap for a larger frame:
 *   # 1. Generate a larger TPC-H lineitem into temp/lineitem.tbl
 *   # 2. Raise the row cap, then run the benchmark:
 *   mvn test -Dtest=ParquetWriterBenchmark#benchmarkRowGroupSizes \
 *            -DmaxRows=60000000 -DargLine="-Xms24g -Xmx24g" -DfailIfNoTests=false
 * For large row groups, also extend ROW_GROUP_SIZES, e.g. add 512MB, 1GB.
 */
public class ParquetWriterBenchmark {

	private static final String TPCH_FILE   = "temp/lineitem.tbl";
	private static final String RESULTS_CSV = "temp/benchmark_results.csv";
	private static final String TEMP_FILE   = System.getProperty("java.io.tmpdir") + "/systemds_tpch_bench.parquet";
	private static final int    RUNS        = 3;
	private static final int    MAX_ROWS    = Integer.getInteger("maxRows", 2_000_000);
	private static final int[]  BATCH_SIZES = { 1, 100, 500, 1000, 5000, 10_000, 50_000, 100_000, 200_000 };
	private static final long[] ROW_GROUP_SIZES = {
		1024 * 1024,        // 1 MB
		8L * 1024 * 1024,   // 8 MB
		16L * 1024 * 1024,  // 16 MB
		32L * 1024 * 1024,  // 32 MB
		64L * 1024 * 1024,  // 64 MB
		128L * 1024 * 1024, // 128 MB (Parquet default)
		256L * 1024 * 1024, // 256 MB
		512L * 1024 * 1024  // 512 MB 
	};

	// TPC-H lineitem schema (16 columns)
	private static final ValueType[] LINEITEM_SCHEMA = {
		ValueType.INT64,  // orderkey
		ValueType.INT64,  // partkey
		ValueType.INT64,  // suppkey
		ValueType.INT32,  // linenumber
		ValueType.FP64,   // quantity
		ValueType.FP64,   // extendedprice
		ValueType.FP64,   // discount
		ValueType.FP64,   // tax
		ValueType.STRING, // returnflag      (3 unique values)
		ValueType.STRING, // linestatus      (2 unique values)
		ValueType.STRING, // shipdate
		ValueType.STRING, // commitdate
		ValueType.STRING, // receiptdate
		ValueType.STRING, // shipinstruct    (4 unique values)
		ValueType.STRING, // shipmode        (7 unique values)
		ValueType.STRING  // comment         
	};

	private static final String[] LINEITEM_NAMES = {
		"orderkey", "partkey", "suppkey", "linenumber",
		"quantity", "extendedprice", "discount", "tax",
		"returnflag", "linestatus", "shipdate", "commitdate",
		"receiptdate", "shipinstruct", "shipmode", "comment"
	};

	// Yellow Taxi January 2023 schema
	private static final String TAXI_FILE = "temp/yellow_tripdata_2023-01.parquet";

	private static final ValueType[] TAXI_SCHEMA = {
		ValueType.INT64,  // VendorID
		ValueType.INT64,  // tpep_pickup_datetime  (epoch micros)
		ValueType.INT64,  // tpep_dropoff_datetime (epoch micros)
		ValueType.FP64,   // passenger_count
		ValueType.FP64,   // trip_distance
		ValueType.FP64,   // RatecodeID
		ValueType.STRING, // store_and_fwd_flag    (2 unique values)
		ValueType.INT64,  // PULocationID
		ValueType.INT64,  // DOLocationID
		ValueType.INT64,  // payment_type
		ValueType.FP64,   // fare_amount
		ValueType.FP64,   // extra
		ValueType.FP64,   // mta_tax
		ValueType.FP64,   // tip_amount
		ValueType.FP64,   // tolls_amount
		ValueType.FP64,   // improvement_surcharge
		ValueType.FP64,   // total_amount
		ValueType.FP64,   // congestion_surcharge
		ValueType.FP64,   // airport_fee
	};

	private static final String[] TAXI_NAMES = {
		"VendorID", "tpep_pickup_datetime", "tpep_dropoff_datetime",
		"passenger_count", "trip_distance", "RatecodeID", "store_and_fwd_flag",
		"PULocationID", "DOLocationID", "payment_type",
		"fare_amount", "extra", "mta_tax", "tip_amount", "tolls_amount",
		"improvement_surcharge", "total_amount", "congestion_surcharge", "airport_fee"
	};

	private PrintWriter csv;
	private static FrameBlock taxiData;

	@After
	public void cleanup() {
		new File(TEMP_FILE).delete();
		if (csv != null) csv.close();
	}

	// @Test  // benchmark: enable manually, requires datasets in temp/
	public void benchmarkWriters() throws Exception {
		FrameBlock data = loadOrSkip();
		int rows = data.getNumRows();

		openCsv();
		System.out.println("\n=== TPC-H Writer Benchmark (" + rows + " rows, median of " + RUNS + " runs) ===\n");
		System.out.printf("%-38s  %12s  %15s%n", "Configuration", "Time (ms)", "Rows/sec");
		System.out.println("-".repeat(70));

		FrameWriterParquet newWriter = new FrameWriterParquet(CompressionCodecName.UNCOMPRESSED, DictEncoding.ALL_ON);

		// Warmup
		new File(TEMP_FILE).delete();
		new FrameWriterParquetLegacy(1000).writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns());
		new File(TEMP_FILE).delete();
		newWriter.writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns());

		for (int batchSize : BATCH_SIZES) {
			long[] times = new long[RUNS];
			for (int run = 0; run < RUNS; run++) {
				new File(TEMP_FILE).delete();
				long start = System.currentTimeMillis();
				new FrameWriterParquetLegacy(batchSize).writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns());
				times[run] = System.currentTimeMillis() - start;
			}
			long med = median(times);
			String label = "Legacy batchSize=" + batchSize;
			System.out.printf("%-38s  %12d  %15.0f%n", label, med, rows * 1000.0 / med);
			csv.printf("batch_sizes,%s,%d,%.0f,,%n", label, med, rows * 1000.0 / med);
		}

		System.out.println("-".repeat(70));

		long[] times = new long[RUNS];
		for (int run = 0; run < RUNS; run++) {
			new File(TEMP_FILE).delete();
			long start = System.currentTimeMillis();
			newWriter.writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns());
			times[run] = System.currentTimeMillis() - start;
		}
		long med = median(times);
		System.out.printf("%-38s  %12d  %15.0f%n", "New WriteSupport", med, rows * 1000.0 / med);
		csv.printf("batch_sizes,New WriteSupport,%d,%.0f,,%n", med, rows * 1000.0 / med);
		System.out.println();
	}

	// @Test  // benchmark: enable manually, requires datasets in temp/
	public void benchmarkDictionaryEncoding() throws Exception {
		FrameBlock data = loadOrSkip();
		int rows = data.getNumRows();

		openCsv();
		System.out.println("\n=== TPC-H Dictionary Encoding Benchmark (" + rows + " rows, median of " + RUNS + " runs) ===\n");
		System.out.printf("%-20s  %12s  %15s%n", "Strategy", "Time (ms)", "Rows/sec");
		System.out.println("-".repeat(52));

		time("encoding", "ALL_ON",      new FrameWriterParquet(CompressionCodecName.UNCOMPRESSED, DictEncoding.ALL_ON),      data, rows);
		time("encoding", "ALL_OFF",     new FrameWriterParquet(CompressionCodecName.UNCOMPRESSED, DictEncoding.ALL_OFF),     data, rows);
		time("encoding", "STRING_ONLY", new FrameWriterParquet(CompressionCodecName.UNCOMPRESSED, DictEncoding.STRING_ONLY), data, rows);
		System.out.println();
	}

	// @Test  // benchmark: enable manually, requires datasets in temp/
	public void benchmarkTaxiEncoding() throws Exception {
		FrameBlock data = loadTaxiOrSkip();
		int rows = data.getNumRows();

		openCsv();
		System.out.println("\n=== Yellow Taxi Encoding Benchmark (" + rows + " rows, median of " + RUNS + " runs) ===\n");
		System.out.printf("%-20s  %12s  %15s%n", "Strategy", "Time (ms)", "Rows/sec");
		System.out.println("-".repeat(52));

		time("taxi_encoding", "ALL_ON",      new FrameWriterParquet(CompressionCodecName.UNCOMPRESSED, DictEncoding.ALL_ON),      data, rows);
		time("taxi_encoding", "ALL_OFF",     new FrameWriterParquet(CompressionCodecName.UNCOMPRESSED, DictEncoding.ALL_OFF),     data, rows);
		time("taxi_encoding", "STRING_ONLY", new FrameWriterParquet(CompressionCodecName.UNCOMPRESSED, DictEncoding.STRING_ONLY), data, rows);
		System.out.println();
	}

	// @Test  // benchmark: enable manually, requires datasets in temp/
	public void benchmarkTaxiBatchSizes() throws Exception {
		FrameBlock data = loadTaxiOrSkip();
		int rows = data.getNumRows();

		openCsv();
		System.out.println("\n=== Yellow Taxi Writer Benchmark (" + rows + " rows, median of " + RUNS + " runs) ===\n");
		System.out.printf("%-38s  %12s  %15s%n", "Configuration", "Time (ms)", "Rows/sec");
		System.out.println("-".repeat(70));

		FrameWriterParquet newWriter = new FrameWriterParquet(CompressionCodecName.UNCOMPRESSED, DictEncoding.ALL_ON);

		new File(TEMP_FILE).delete();
		new FrameWriterParquetLegacy(1000).writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns());
		new File(TEMP_FILE).delete();
		newWriter.writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns());

		for (int batchSize : BATCH_SIZES) {
			long[] times = new long[RUNS];
			for (int run = 0; run < RUNS; run++) {
				new File(TEMP_FILE).delete();
				long start = System.currentTimeMillis();
				new FrameWriterParquetLegacy(batchSize).writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns());
				times[run] = System.currentTimeMillis() - start;
			}
			long med = median(times);
			String label = "Legacy batchSize=" + batchSize;
			System.out.printf("%-38s  %12d  %15.0f%n", label, med, rows * 1000.0 / med);
			csv.printf("taxi_batch_sizes,%s,%d,%.0f,,%n", label, med, rows * 1000.0 / med);
		}

		System.out.println("-".repeat(70));

		long[] times = new long[RUNS];
		for (int run = 0; run < RUNS; run++) {
			new File(TEMP_FILE).delete();
			long start = System.currentTimeMillis();
			newWriter.writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns());
			times[run] = System.currentTimeMillis() - start;
		}
		long med = median(times);
		System.out.printf("%-38s  %12d  %15.0f%n", "New WriteSupport", med, rows * 1000.0 / med);
		csv.printf("taxi_batch_sizes,New WriteSupport,%d,%.0f,,%n", med, rows * 1000.0 / med);
		System.out.println();
	}

	// @Test  // benchmark: enable manually, requires datasets in temp/
	public void benchmarkCompressionCodecs() throws Exception {
		FrameBlock data = loadOrSkip();
		int rows = data.getNumRows();

		openCsv();
		System.out.println("\n=== TPC-H Compression Codec Benchmark (" + rows + " rows, median of " + RUNS + " runs) ===\n");
		System.out.printf("%-20s  %12s  %15s  %12s  %10s%n", "Codec", "Time (ms)", "Rows/sec", "Size (MB)", "Ratio");
		System.out.println("-".repeat(78));

		long base = timeWithSize("compression", "UNCOMPRESSED", new FrameWriterParquet(CompressionCodecName.UNCOMPRESSED, DictEncoding.ALL_ON), data, rows, -1);
		timeWithSize("compression", "SNAPPY", new FrameWriterParquet(CompressionCodecName.SNAPPY, DictEncoding.ALL_ON), data, rows, base);
		timeWithSize("compression", "ZSTD",   new FrameWriterParquet(CompressionCodecName.ZSTD,   DictEncoding.ALL_ON), data, rows, base);
		timeWithSize("compression", "GZIP",   new FrameWriterParquet(CompressionCodecName.GZIP,   DictEncoding.ALL_ON), data, rows, base);
		System.out.println();
	}

	// @Test  // benchmark: enable manually, requires datasets in temp/
	public void benchmarkTaxiCompression() throws Exception {
		FrameBlock data = loadTaxiOrSkip();
		int rows = data.getNumRows();

		openCsv();
		System.out.println("\n=== Yellow Taxi Compression Codec Benchmark (" + rows + " rows, median of " + RUNS + " runs) ===\n");
		System.out.printf("%-20s  %12s  %15s  %12s  %10s%n", "Codec", "Time (ms)", "Rows/sec", "Size (MB)", "Ratio");
		System.out.println("-".repeat(78));

		long base = timeWithSize("taxi_compression", "UNCOMPRESSED", new FrameWriterParquet(CompressionCodecName.UNCOMPRESSED, DictEncoding.ALL_ON), data, rows, -1);
		timeWithSize("taxi_compression", "SNAPPY", new FrameWriterParquet(CompressionCodecName.SNAPPY, DictEncoding.ALL_ON), data, rows, base);
		timeWithSize("taxi_compression", "ZSTD",   new FrameWriterParquet(CompressionCodecName.ZSTD,   DictEncoding.ALL_ON), data, rows, base);
		timeWithSize("taxi_compression", "GZIP",   new FrameWriterParquet(CompressionCodecName.GZIP,   DictEncoding.ALL_ON), data, rows, base);
		System.out.println();
	}

	// @Test  // benchmark: enable manually, requires datasets in temp/
	public void benchmarkRowGroupSizes() throws Exception {
		FrameBlock data = loadOrSkip();
		int rows = data.getNumRows();

		openCsv();
		System.out.println("\n=== TPC-H Row Group Size Benchmark (" + rows + " rows, median of " + RUNS + " runs) ===\n");
		System.out.printf("%-20s  %12s  %15s%n", "Row Group Size", "Time (ms)", "Rows/sec");
		System.out.println("-".repeat(52));

		for (long rowGroupSize : ROW_GROUP_SIZES) {
			String label = (rowGroupSize / (1024 * 1024)) + "MB";
			time("row_group_sizes", label,
				new FrameWriterParquet(CompressionCodecName.ZSTD, DictEncoding.ALL_ON, rowGroupSize), data, rows);
		}
		System.out.println();
	}

	private FrameBlock loadOrSkip() throws Exception {
		File f = new File(TPCH_FILE);
		if (!f.exists()) {
			System.out.println();
			System.out.println("===================================================");
			System.out.println("TPC-H benchmark skipped, dataset not found");
			System.out.println("To reproduce:");
			System.out.println("  1. Install DuckDB:  https://duckdb.org");
			System.out.println("  2. Open shell:      duckdb");
			System.out.println("  3. Run in DuckDB:   INSTALL tpch;");
			System.out.println("                      LOAD tpch;");
			System.out.println("                      CALL dbgen(sf=1);");
			System.out.println("                      COPY lineitem TO '<systemds>/temp/lineitem.tbl'");
			System.out.println("                        (DELIMITER '|', HEADER false);");
			System.out.println("===================================================");
			Assume.assumeTrue("TPC-H dataset not found at " + TPCH_FILE, false);
		}
		return loadLineitem(f);
	}

	private void openCsv() throws Exception {
		new File("temp").mkdirs();
		boolean exists = new File(RESULTS_CSV).exists();
		csv = new PrintWriter(new FileWriter(RESULTS_CSV, true));
		if (!exists)
			csv.println("benchmark,label,time_ms,rows_per_sec,size_mb,compression_ratio");
		csv.flush();
	}

	private void time(String category, String label, FrameWriterParquet writer, FrameBlock data, int rows) throws Exception {
		new File(TEMP_FILE).delete();
		writer.writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns()); // warmup

		long[] times = new long[RUNS];
		for (int run = 0; run < RUNS; run++) {
			new File(TEMP_FILE).delete();
			long start = System.currentTimeMillis();
			writer.writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns());
			times[run] = System.currentTimeMillis() - start;
		}
		long med = median(times);
		System.out.printf("%-20s  %12d  %15.0f%n", label, med, rows * 1000.0 / med);
		csv.printf("%s,%s,%d,%.0f,,%n", category, label, med, rows * 1000.0 / med);
	}

	private long timeWithSize(String category, String label, FrameWriterParquet writer, FrameBlock data, int rows, long baseSize) throws Exception {
		new File(TEMP_FILE).delete();
		writer.writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns()); // warmup

		long[] times = new long[RUNS];
		for (int run = 0; run < RUNS; run++) {
			new File(TEMP_FILE).delete();
			long start = System.currentTimeMillis();
			writer.writeFrameToHDFS(data, TEMP_FILE, rows, data.getNumColumns());
			times[run] = System.currentTimeMillis() - start;
		}
		long med = median(times);
		long size = new File(TEMP_FILE).length();
		double mb = size / (1024.0 * 1024.0);
		String ratio = baseSize > 0 ? String.format("%.2fx", (double) baseSize / size) : "baseline";
		System.out.printf("%-20s  %12d  %15.0f  %12.2f  %10s%n", label, med, rows * 1000.0 / med, mb, ratio);
		csv.printf("%s,%s,%d,%.0f,%.2f,%s%n", category, label, med, rows * 1000.0 / med, mb, ratio);
		return size;
	}

	private static long median(long[] times) {
		long[] sorted = times.clone();
		Arrays.sort(sorted);
		return sorted[sorted.length / 2];
	}

	private FrameBlock loadTaxiOrSkip() throws Exception {
		if (!new File(TAXI_FILE).exists()) {
			System.out.println("=== Taxi benchmark skipped — dataset not found ===");
			System.out.println("Download yellow_tripdata_2023-01.parquet from NYC TLC");
			System.out.println("and place it at: " + TAXI_FILE);
			System.out.println("===================================================");
			Assume.assumeTrue("Yellow Taxi dataset not found at " + TAXI_FILE, false);
		}
		if (taxiData == null) {
			System.out.print("Reading " + TAXI_FILE + " ... ");
			long rlen = readParquetRowCount(TAXI_FILE);
			taxiData = new FrameReaderParquet().readFrameFromHDFS(
				TAXI_FILE, TAXI_SCHEMA, TAXI_NAMES, rlen, TAXI_SCHEMA.length);
			System.out.println(taxiData.getNumRows() + " rows loaded.");
		}
		return taxiData;
	}

	private static long readParquetRowCount(String fname) throws Exception {
		Configuration conf = ConfigurationManager.getCachedJobConf();
		Path path = new Path(fname);
		try (ParquetFileReader r = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))) {
			return r.getFooter().getBlocks().stream().mapToLong(b -> b.getRowCount()).sum();
		}
	}

	private static FrameBlock loadLineitem(File f) throws Exception {
		System.out.print("Loading " + f.getPath() + " ... ");
		List<String[]> rows = new ArrayList<>();
		try (BufferedReader br = new BufferedReader(new FileReader(f))) {
			String line;
			while ((line = br.readLine()) != null && rows.size() < MAX_ROWS) {
				if (line.isEmpty()) continue;
				if (line.endsWith("|")) line = line.substring(0, line.length() - 1);
				rows.add(line.split("\\|", -1));
			}
		}
		String[][] data = rows.toArray(new String[0][]);
		System.out.println(data.length + " rows loaded.");
		return new FrameBlock(LINEITEM_SCHEMA, LINEITEM_NAMES, data);
	}
}
