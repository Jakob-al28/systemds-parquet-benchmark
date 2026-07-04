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
package org.apache.sysds.test.functions.io.delta;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.PrintWriter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.commons.io.FileUtils;
import org.apache.sysds.common.Types.ValueType;
import org.apache.sysds.conf.ConfigurationManager;
import org.apache.sysds.conf.DMLConfig;
import org.apache.sysds.runtime.frame.data.FrameBlock;
import org.apache.sysds.runtime.io.FrameReaderDelta;
import org.apache.sysds.runtime.io.FrameWriterDelta;
import org.junit.After;
import org.junit.Assume;
import org.junit.Test;

/**
 * Benchmark for the Delta frame read path, comparing the two parquet-mr APIs the reader can use
 * to decode the table's data files: the kernel default engine's row-record API ({@code ParquetReader})
 * against the column API ({@code ColumnReadStoreImpl}/{@code ColumnReader}). 
 *
 * The timing procedure mirrors {@code ParquetReaderBenchmark}.
 *
 * Off by default; enable with {@code -DrunDeltaBenchmark=true}:
 *   JAVA_HOME=.../jdk-17 mvn test -Dtest=DeltaFrameReadEngineBenchmark \
 *       -DrunDeltaBenchmark=true -DmaxRows=30000000 -DargLine="-Xms48g -Xmx48g"
 */
public class DeltaFrameReadEngineBenchmark {

	private static final String TPCH_FILE   = "temp/lineitem.tbl";
	private static final String RESULTS_CSV = "temp/benchmark_results.csv";
	private static final String DELTA_DIR   = System.getProperty("java.io.tmpdir") + "/systemds_delta_bench_delta";
	private static final int    RUNS        = 7;
	// override on larger machine with -DmaxRows=... (e.g. -DmaxRows=30000000)
	private static final int    MAX_ROWS    = Integer.getInteger("maxRows", 2_000_000);

	// TPC-H lineitem schema
	private static final ValueType[] LINEITEM_SCHEMA = {
		ValueType.INT64, ValueType.INT64, ValueType.INT64, ValueType.INT32,
		ValueType.FP64,  ValueType.FP64,  ValueType.FP64,  ValueType.FP64,
		ValueType.STRING, ValueType.STRING, ValueType.STRING, ValueType.STRING,
		ValueType.STRING, ValueType.STRING, ValueType.STRING, ValueType.STRING
	};
	private static final String[] LINEITEM_NAMES = {
		"orderkey", "partkey", "suppkey", "linenumber",
		"quantity", "extendedprice", "discount", "tax",
		"returnflag", "linestatus", "shipdate", "commitdate",
		"receiptdate", "shipinstruct", "shipmode", "comment"
	};

	private PrintWriter csv;

	@After
	public void cleanup() {
		FileUtils.deleteQuietly(new File(DELTA_DIR));
		if (csv != null) csv.close();
	}

	@Test
	public void benchmarkDeltaRead() throws Exception {
		// off in normal builds; enable with -DrunDeltaBenchmark=true
		Assume.assumeTrue("set -DrunDeltaBenchmark=true to run", Boolean.getBoolean("runDeltaBenchmark"));
		ReadSpec spec = writeDeltaTable(loadLineitemOrSkip());
		runReadBenchmark("read_tpch_delta", spec);
	}

	private static final class ReadSpec {
		final ValueType[] schema; final String[] names; final int rows; final int cols;
		final FrameBlock source; // kept for the pre-timing correctness check
		ReadSpec(ValueType[] schema, String[] names, int rows, int cols, FrameBlock source) {
			this.schema = schema; this.names = names; this.rows = rows; this.cols = cols; this.source = source;
		}
	}

	private ReadSpec writeDeltaTable(FrameBlock data) throws Exception {
		int rows = data.getNumRows(), cols = data.getNumColumns();
		ReadSpec spec = new ReadSpec(data.getSchema(), data.getColumnNames(), rows, cols, data);
		FileUtils.deleteQuietly(new File(DELTA_DIR));
		new FrameWriterDelta().writeFrameToHDFS(data, DELTA_DIR, rows, cols);
		return spec;
	}

	/**
	 * Times {@link FrameReaderDelta} with the column-API engine on and off (toggled through the
	 * {@code sysds.io.delta.reader.columnapi} config)
	 */
	private void runReadBenchmark(String category, ReadSpec spec) throws Exception {
		final ValueType[] schema = spec.schema;
		final String[] names = spec.names;
		final int rows = spec.rows, cols = spec.cols;

		// correctness: each engine reproduces the source data (sampled), one frame at a time
		FrameBlock dDefault = readWith(false, schema, names, rows, cols);
		assertSampledEquals("Delta (default)", spec.source, dDefault, rows, cols);
		dDefault = null;
		System.gc();

		FrameBlock dColApi = readWith(true, schema, names, rows, cols);
		assertSampledEquals("Delta (colAPI)", spec.source, dColApi, rows, cols);
		dColApi = null;
		System.gc();

		openCsv();
		System.out.println("\n=== Delta Frame Read Benchmark [" + category + "] (" + rows + " rows, median of " + RUNS + " runs) ===\n");
		System.out.printf("%-24s  %12s  %15s  %s%n", "Reader", "Median (ms)", "Rows/sec", "[runs]");
		System.out.println("-".repeat(72));

		timeRead(category, "Delta default engine", () -> readWith(false, schema, names, rows, cols), rows);
		timeRead(category, "Delta colAPI engine", () -> readWith(true, schema, names, rows, cols), rows);
		System.out.println();

		File deltaDataDir = new File(DELTA_DIR);
		long deltaFiles = deltaDataDir.exists()
			? Arrays.stream(deltaDataDir.listFiles((dir, fn) -> fn.endsWith(".parquet"))).count() : -1;
		System.out.println("Delta table data-file count: " + deltaFiles);
	}

	private static FrameBlock readWith(boolean columnApi, ValueType[] schema, String[] names, int rows, int cols)
		throws Exception {
		ConfigurationManager.getDMLConfig().setTextValue(DMLConfig.DELTA_READER_COLUMN_API, String.valueOf(columnApi));
		return new FrameReaderDelta().readFrameFromHDFS(DELTA_DIR, schema, names, rows, cols);
	}

	private interface ReadAction { FrameBlock run() throws Exception; }

	/** Sampled full-width equality of a read result against the source frame. */
	private static void assertSampledEquals(String label, FrameBlock expected, FrameBlock actual, int rows, int cols) {
		org.junit.Assert.assertEquals(label + " row count", rows, actual.getNumRows());
		for (int r = 0; r < rows; r += 997)
			for (int c = 0; c < cols; c++)
				org.junit.Assert.assertEquals(label + " mismatch at (" + r + "," + c + ")",
					expected.get(r, c), actual.get(r, c));
	}

	private void timeRead(String category, String label, ReadAction action, int rows) throws Exception {
		action.run(); // warmup

		long[] times = new long[RUNS];
		for (int run = 0; run < RUNS; run++) {
			long start = System.currentTimeMillis();
			FrameBlock result = action.run();
			times[run] = System.currentTimeMillis() - start;
			result = null;
			System.gc();
		}
		long med = median(times);
		long min = Arrays.stream(times).min().orElse(med);
		long max = Arrays.stream(times).max().orElse(med);
		System.out.printf("%-24s  %12d  %15.0f  %14s  %s%n", label, med, rows * 1000.0 / med, meanStd(times), Arrays.toString(times));
		// columns: benchmark,label,time_ms(median),rows_per_sec,min_ms,max_ms
		csv.printf("%s,%s,%d,%.0f,%d,%d%n", category, label, med, rows * 1000.0 / med, min, max);
		csv.flush();
	}

	private static long median(long[] times) {
		long[] sorted = times.clone();
		Arrays.sort(sorted);
		return sorted[sorted.length / 2];
	}

	private static String meanStd(long[] times) {
		double mean = Arrays.stream(times).average().orElse(0);
		double var = Arrays.stream(times).mapToDouble(t -> (t - mean) * (t - mean)).average().orElse(0);
		return String.format("%.0f+-%.0f ms", mean, Math.sqrt(var));
	}

	private void openCsv() throws Exception {
		new File("temp").mkdirs();
		boolean exists = new File(RESULTS_CSV).exists();
		csv = new PrintWriter(new FileWriter(RESULTS_CSV, true));
		if (!exists)
			csv.println("benchmark,label,time_ms,rows_per_sec,size_mb,compression_ratio");
		csv.flush();
	}

	private FrameBlock loadLineitemOrSkip() throws Exception {
		File f = new File(TPCH_FILE);
		if (!f.exists()) {
			System.out.println("=== TPC-H read benchmark skipped, dataset not found at " + TPCH_FILE + " ===");
			Assume.assumeTrue("TPC-H dataset not found at " + TPCH_FILE, false);
		}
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
		String[][] arr = rows.toArray(new String[0][]);
		System.out.println(arr.length + " rows loaded.");
		return new FrameBlock(LINEITEM_SCHEMA, LINEITEM_NAMES, arr);
	}

}
