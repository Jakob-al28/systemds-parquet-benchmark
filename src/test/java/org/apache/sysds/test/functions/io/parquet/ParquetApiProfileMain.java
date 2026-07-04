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

/**
 * Steady-state driver for profiling ONE parquet-mr read API in isolation (no Delta, no FrameBlock
 * materialization) so an async-profiler flame graph shows exactly where the time goes. Writes the
 * TPC-H lineitem frame to a plain parquet file once, then decodes it in an unbounded loop.
 *
 * <p>Args: {@code <api> <maxRows>} where api is {@code row} (ParquetReader/GroupReadSupport, the
 * API the Delta Kernel default engine uses) or {@code col} (ColumnReadStoreImpl/ColumnReader).</p>
 *
 * <p>Run under async-profiler, e.g.:
 * <pre>
 *   java -cp target/test-classes:target/classes:$(deps) \
 *     -agentpath:/path/libasyncProfiler.so=start,event=cpu,file=temp/rowrecord.html \
 *     org.apache.sysds.test.functions.io.parquet.ParquetApiProfileMain row 2000000
 * </pre></p>
 */
public class ParquetApiProfileMain {

	private static final String TPCH_FILE = "temp/lineitem.tbl";
	private static final String TEMP_FILE = System.getProperty("java.io.tmpdir") + "/systemds_api_profile.parquet";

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

	public static void main(String[] args) throws Exception {
		String api = args.length > 0 ? args[0] : "row";
		int maxRows = args.length > 1 ? Integer.parseInt(args[1]) : 2_000_000;

		FrameBlock data = loadLineitem(maxRows);
		int rows = data.getNumRows(), cols = data.getNumColumns();
		new File(TEMP_FILE).delete();
		new FrameWriterParquet().writeFrameToHDFS(data, TEMP_FILE, rows, cols);
		data = null;
		System.gc();

		final Configuration conf = ConfigurationManager.getCachedJobConf();
		final Path path = new Path(TEMP_FILE);
		final boolean rowApi = api.equalsIgnoreCase("row");
		System.out.println("Profiling API=" + (rowApi ? "row-record (ParquetReader)" : "column (ColumnReader)")
			+ ", " + rows + " rows x " + cols + " cols; looping until killed.");

		long checksum = 0, iter = 0;
		while (true) {
			checksum += rowApi ? decodeRowRecord(path, conf) : decodeColumn(path, conf);
			if (++iter % 10 == 0)
				System.out.println("iter " + iter + " (checksum guard " + checksum + ")");
		}
	}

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
						default:     checksum += g.getBinary(f, 0).hashCode(); break;
					}
				}
			}
		}
		return checksum;
	}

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
								default:     checksum += cr.getBinary().hashCode(); break;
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

	private static FrameBlock loadLineitem(int maxRows) throws Exception {
		File f = new File(TPCH_FILE);
		if (!f.exists())
			throw new IllegalStateException("TPC-H dataset not found at " + TPCH_FILE);
		List<String[]> rows = new ArrayList<>();
		try (BufferedReader br = new BufferedReader(new FileReader(f))) {
			String line;
			while ((line = br.readLine()) != null && rows.size() < maxRows) {
				if (line.isEmpty()) continue;
				if (line.endsWith("|")) line = line.substring(0, line.length() - 1);
				rows.add(line.split("\\|", -1));
			}
		}
		return new FrameBlock(LINEITEM_SCHEMA, LINEITEM_NAMES, rows.toArray(new String[0][]));
	}
}
