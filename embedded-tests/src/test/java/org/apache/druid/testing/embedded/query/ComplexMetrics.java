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

package org.apache.druid.testing.embedded.query;

import org.apache.druid.guice.BloomFilterExtensionModule;
import org.apache.druid.initialization.DruidModule;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchBuildAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchModule;
import org.apache.druid.query.aggregation.datasketches.kll.KllDoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.kll.KllFloatsSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.kll.KllSketchModule;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchModule;
import org.apache.druid.query.aggregation.datasketches.theta.SketchMergeAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.theta.SketchModule;
import org.apache.druid.query.aggregation.datasketches.tuple.ArrayOfDoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.tuple.ArrayOfDoublesSketchModule;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountBuildAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountModule;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountBuildAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountModule;
import org.apache.druid.query.aggregation.firstlast.last.DoubleLastAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.FloatLastAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.LongLastAggregatorFactory;
import org.apache.druid.query.aggregation.firstlast.last.StringLastAggregatorFactory;
import org.apache.druid.query.aggregation.histogram.ApproximateHistogramAggregatorFactory;
import org.apache.druid.query.aggregation.histogram.ApproximateHistogramDruidModule;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogram;
import org.apache.druid.query.aggregation.histogram.FixedBucketsHistogramAggregatorFactory;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesAggregatorFactory;
import org.apache.druid.query.aggregation.stats.DruidStatsModule;
import org.apache.druid.query.aggregation.tdigestsketch.TDigestConfig;
import org.apache.druid.query.aggregation.tdigestsketch.TDigestSketchAggregatorFactory;
import org.apache.druid.query.aggregation.tdigestsketch.TDigestSketchModule;
import org.apache.druid.query.aggregation.variance.VarianceAggregatorFactory;
import org.apache.druid.testing.embedded.indexing.Resources;

import java.util.List;

/**
 * Aggregators and extensions for a datasource with a column of each complex type that SQL results can have, over the
 * rows of {@link Resources.InlineData#CSV_10_DAYS}.
 */
public final class ComplexMetrics
{
  private ComplexMetrics()
  {
    // No instantiation.
  }

  @SuppressWarnings("unchecked")
  public static Class<? extends DruidModule>[] extensions()
  {
    return new Class[]{
        ApproximateHistogramDruidModule.class,
        ArrayOfDoublesSketchModule.class,
        Bitmap32ExactCountModule.class,
        Bitmap64ExactCountModule.class,
        BloomFilterExtensionModule.class,
        DoublesSketchModule.class,
        DruidStatsModule.class,
        HllSketchModule.class,
        KllSketchModule.class,
        SketchModule.class,
        TDigestSketchModule.class
    };
  }

  public static AggregatorFactory[] aggregators()
  {
    return new AggregatorFactory[]{
        new HyperUniquesAggregatorFactory("hyperUnique", "item"),
        new Bitmap32ExactCountBuildAggregatorFactory("bitmap32", "value"),
        new Bitmap64ExactCountBuildAggregatorFactory("bitmap64", "value"),
        new VarianceAggregatorFactory("variance", "value", null, "double"),
        new ApproximateHistogramAggregatorFactory("approximateHistogram", "value", null, null, null, null, true),
        new FixedBucketsHistogramAggregatorFactory(
            "fixedBucketsHistogram",
            "value",
            10,
            0,
            2000,
            FixedBucketsHistogram.OutlierHandlingMode.OVERFLOW,
            true
        ),
        new HllSketchBuildAggregatorFactory("hll", "item", null, null, null, null, false),
        new SketchMergeAggregatorFactory("theta", "item", 1024, null, null, null),
        new DoublesSketchAggregatorFactory("quantiles", "value", null),
        new ArrayOfDoublesSketchAggregatorFactory("tuple", "item", 1024, List.of("value"), null),
        new TDigestSketchAggregatorFactory("tDigest", "value", null, TDigestConfig.builder().build()),
        new KllDoublesSketchAggregatorFactory("kllDoubles", "value", null, null),
        new KllFloatsSketchAggregatorFactory("kllFloats", "value", null, null),
        new StringLastAggregatorFactory("stringLast", "item", null, 1024),
        new LongLastAggregatorFactory("longLast", "value", null),
        new DoubleLastAggregatorFactory("doubleLast", "value", null),
        new FloatLastAggregatorFactory("floatLast", "value", null)
    };
  }
}
