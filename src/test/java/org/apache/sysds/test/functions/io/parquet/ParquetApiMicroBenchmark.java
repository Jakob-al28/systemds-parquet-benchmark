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
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ColumnReader;
import org.apache.parquet.column.impl.ColumnReadStoreImpl;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetReader;
import org.apache.parquet.hadoop.example.GroupReadSupport;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.hadoop.util.HadoopInputFile;
import org.apache.parquet.io.api.Converter;
import org.apache.parquet.io.api.GroupConverter;
import org.apache.parquet.io.api.PrimitiveConverter;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName;
import org.apache.sysds.common.Types.ValueType;
import org.apache.sysds.conf.ConfigurationManager;
import org.apache.sysds.runtime.frame.data.FrameBlock;
import org.apache.sysds.runtime.io.FrameWriterParquet;
import org.junit.Assume;
import org.junit.Test;

/**
 * Isolates the single variable behind the Delta read speedup: decoding the SAME plain parquet file
 * with parquet-mr's two read APIs and nothing else in the path (no Delta Kernel, no FrameBlock, no
 * SystemDS reader).
 *
 *   A. row-record API : {@code org.apache.parquet.hadoop.ParquetReader} + GroupReadSupport - the
 *                       API the Delta Kernel default engine uses (walks each row through a
 *                       RecordMaterializer/GroupConverter tree, one callback per cell per row).
 *   B. column API     : {@code ColumnReadStoreImpl}/{@code ColumnReader} - the API this branch's
 *                       ColumnApiDeltaEngine and PR #2528's FrameReaderParquet use (pulls values
 *                       straight off each column, no record assembly).
 *
 * Both fully decode every cell and fold it into a checksum (so the JIT cannot elide the work), and
 * the checksums are asserted equal so the two APIs are proven to read identical data. Timing is
 * warmup + median-of-RUNS. This measures ONLY the parquet-mr API difference.
 *
 * Off by default; enable with {@code -DrunApiBenchmark=true} (JDK 17):
 *   JAVA_HOME=.../jdk-17 mvn test -Dtest=ParquetApiMicroBenchmark -DrunApiBenchmark=true -DmaxRows=2000000
 */
public class ParquetApiMicroBenchmark {

	private static final String TPCH_FILE = "temp/lineitem.tbl";
	private static final String TEMP_FILE = System.getProperty("java.io.tmpdir") + "/systemds_api_micro.parquet";
	private static final int    RUNS      = 7;
	private static final int    MAX_ROWS  = Integer.getInteger("maxRows", 2_000_000);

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

	@Test
	public void benchmarkApis() throws Exception {
		Assume.assumeTrue("set -DrunApiBenchmark=true to run", Boolean.getBoolean("runApiBenchmark"));
		FrameBlock full = loadLineitemOrSkip();
		final Configuration conf = ConfigurationManager.getCachedJobConf();

		// column-count gradient: if the gap is per-cell record-assembly overhead (not a fixed
		// per-file cost), the row-record/column speedup grows with the number of columns.
		final int[] colCounts = {1, 4, 8, 16};

		System.out.println("\n=== parquet-mr row-record vs column API, column-count gradient ("
			+ full.getNumRows() + " rows, median of " + RUNS + " runs) ===\n");
		System.out.printf("%-6s  %16s  %16s  %10s%n", "cols", "row-record (ms)", "column API (ms)", "speedup");
		System.out.println("-".repeat(56));

		for(int nc : colCounts) {
			FrameBlock sub = projectFirstCols(full, nc);
			int rows = sub.getNumRows();
			new File(TEMP_FILE).delete();
			new FrameWriterParquet().writeFrameToHDFS(sub, TEMP_FILE, rows, nc);
			sub = null;
			System.gc();

			final Path path = new Path(TEMP_FILE);
			// prove both APIs decode identical data before trusting the timing
			long csRow = decodeRowRecord(path, conf);
			long csCol = decodeColumn(path, conf);
			org.junit.Assert.assertEquals(nc + " cols: APIs decoded different data", csRow, csCol);

			long[] tRow = time(() -> decodeRowRecord(path, conf));
			long[] tCol = time(() -> decodeColumn(path, conf));
			long mRow = median(tRow), mCol = median(tCol);
			System.out.printf("%-6d  %16d  %16d  %9.2fx%n", nc, mRow, mCol, (double) mRow / mCol);
		}
		new File(TEMP_FILE).delete();
		System.out.println("\nGrowing speedup with column count => the gap is per-cell record"
			+ " assembly, not a fixed per-file cost.");
	}

	/** Project the first {@code nc} columns of a frame (same rows) for the column-count sweep. */
	private static FrameBlock projectFirstCols(FrameBlock full, int nc) {
		return full.slice(0, full.getNumRows() - 1, 0, nc - 1, false, null);
	}

	// ---- A. row-record API: ParquetReader + GroupReadSupport (what the Delta default engine uses) ----
	private static long decodeRowRecord(Path path, Configuration conf) throws Exception {
		long checksum = 0;
		try (ParquetReader<Group> reader = ParquetReader.builder(new GroupReadSupport(), path).withConf(conf).build()) {
			Group g;
			while ((g = reader.read()) != null) {
				int nf = g.getType().getFieldCount();
				for (int f = 0; f < nf; f++) {
					if (g.getFieldRepetitionCount(f) == 0) continue;
					PrimitiveTypeName t = g.getType().getType(f).asPrimitiveType().getPrimitiveTypeName();
					switch (t) {
						case INT64:  checksum += g.getLong(f, 0); break;
						case INT32:  checksum += g.getInteger(f, 0); break;
						case DOUBLE: checksum += Double.doubleToLongBits(g.getDouble(f, 0)); break;
						case FLOAT:  checksum += Float.floatToIntBits(g.getFloat(f, 0)); break;
						case BOOLEAN:checksum += g.getBoolean(f, 0) ? 1 : 0; break;
						default:     checksum += g.getBinary(f, 0).hashCode(); break; // BINARY (string)
					}
				}
			}
		}
		return checksum;
	}

	// ---- B. column API: ColumnReadStoreImpl / ColumnReader (what ColumnApiDeltaEngine + PR #2528 use) ----
	private static long decodeColumn(Path path, Configuration conf) throws Exception {
		long checksum = 0;
		try (ParquetFileReader reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, conf))) {
			ParquetMetadata meta = reader.getFooter();
			MessageType schema = meta.getFileMetaData().getSchema();
			String createdBy = meta.getFileMetaData().getCreatedBy();
			GroupConverter root = newNoOpRoot(schema);
			PageReadStore pages;
			while ((pages = reader.readNextRowGroup()) != null) {
				int nrow = (int) pages.getRowCount();
				ColumnReadStoreImpl store = new ColumnReadStoreImpl(pages, root, schema, createdBy);
				for (ColumnDescriptor desc : schema.getColumns()) {
					ColumnReader cr = store.getColumnReader(desc);
					int maxDef = desc.getMaxDefinitionLevel();
					PrimitiveTypeName t = desc.getPrimitiveType().getPrimitiveTypeName();
					for (int r = 0; r < nrow; r++) {
						if (cr.getCurrentDefinitionLevel() == maxDef) {
							switch (t) {
								case INT64:  checksum += cr.getLong(); break;
								case INT32:  checksum += cr.getInteger(); break;
								case DOUBLE: checksum += Double.doubleToLongBits(cr.getDouble()); break;
								case FLOAT:  checksum += Float.floatToIntBits(cr.getFloat()); break;
								case BOOLEAN:checksum += cr.getBoolean() ? 1 : 0; break;
								default:     checksum += cr.getBinary().hashCode(); break; // BINARY (string)
							}
						}
						cr.consume();
					}
				}
			}
		}
		return checksum;
	}

	private static GroupConverter newNoOpRoot(MessageType schema) {
		final int n = schema.getFieldCount();
		final PrimitiveConverter[] leaves = new PrimitiveConverter[n];
		for (int i = 0; i < n; i++)
			leaves[i] = new PrimitiveConverter() {};
		return new GroupConverter() {
			@Override public Converter getConverter(int fieldIndex) { return leaves[fieldIndex]; }
			@Override public void start() {}
			@Override public void end() {}
		};
	}

	private interface Decode { long run() throws Exception; }

	private static long[] time(Decode d) throws Exception {
		d.run(); // warmup
		long[] times = new long[RUNS];
		for (int i = 0; i < RUNS; i++) {
			long s = System.currentTimeMillis();
			d.run();
			times[i] = System.currentTimeMillis() - s;
			System.gc();
		}
		return times;
	}

	private static void report(String label, long[] times, int rows) {
		long med = median(times);
		System.out.printf("%-34s  %12d  %15.0f  %s%n", label, med, rows * 1000.0 / med, Arrays.toString(times));
	}

	private static long median(long[] t) {
		long[] s = t.clone();
		Arrays.sort(s);
		return s[s.length / 2];
	}

	private FrameBlock loadLineitemOrSkip() throws Exception {
		File f = new File(TPCH_FILE);
		if (!f.exists()) {
			System.out.println("=== skipped, dataset not found at " + TPCH_FILE + " ===");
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
