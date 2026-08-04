/*
 * Copyright (C) 2024 Google LLC
 *
 * Licensed under the Apache License, Version 2.0 (the "License"); you may not
 * use this file except in compliance with the License. You may obtain a copy of
 * the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
 * WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
 * License for the specific language governing permissions and limitations under
 * the License.
 */
package com.google.cloud.teleport.v2.transforms;

import com.google.api.services.bigquery.model.TableRow;
import com.google.api.services.bigquery.model.TableSchema;
import com.google.cloud.teleport.v2.utils.BigQueryAvroUtils;
import java.io.Serializable;
import java.util.Objects;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.beam.sdk.coders.Coder;
import org.apache.beam.sdk.coders.SerializableCoder;
import org.apache.beam.sdk.io.gcp.bigquery.DynamicDestinations;
import org.apache.beam.sdk.io.gcp.bigquery.TableDestination;
import org.apache.beam.sdk.values.KV;
import org.apache.beam.sdk.values.ValueInSingleWindow;

public class BigQueryDynamicDestination
    extends DynamicDestinations<
        KV<GenericRecord, TableRow>, BigQueryDynamicDestination.AvroSchemaDestination> {

  private final String projectName;
  private final String datasetName;
  private final String tableNamePrefix;
  private final boolean persistKafkaKey;

  public static BigQueryDynamicDestination of(
      String projectName, String datasetName, String tableNamePrefix, boolean persistKafkaKey) {
    return new BigQueryDynamicDestination(
        projectName, datasetName, tableNamePrefix, persistKafkaKey);
  }

  private BigQueryDynamicDestination(
      String projectName, String datasetName, String tableNamePrefix, boolean persistKafkaKey) {
    this.projectName = projectName;
    this.datasetName = datasetName;
    this.tableNamePrefix = tableNamePrefix;
    this.persistKafkaKey = persistKafkaKey;
  }

  @Override
  public AvroSchemaDestination getDestination(
      ValueInSingleWindow<KV<GenericRecord, TableRow>> element) {
    Schema schema = element.getValue().getKey().getSchema();
    return new AvroSchemaDestination(getTableSpec(schema), schema.toString());
  }

  @Override
  public TableDestination getTable(AvroSchemaDestination destination) {
    return new TableDestination(destination.tableSpec, null);
  }

  @Override
  public TableSchema getSchema(AvroSchemaDestination destination) {
    Schema schema = new Schema.Parser().parse(destination.schemaString);
    return BigQueryAvroUtils.convertAvroSchemaToTableSchema(schema, this.persistKafkaKey);
  }

  @Override
  public Coder<AvroSchemaDestination> getDestinationCoder() {
    return SerializableCoder.of(AvroSchemaDestination.class);
  }

  private String getTableSpec(Schema schema) {
    String sanitizedNamespace = BigQueryAvroUtils.sanitizeString(schema.getNamespace());
    String sanitizedName = BigQueryAvroUtils.sanitizeString(schema.getName());

    String bqQualifiedFullName =
        sanitizedNamespace + (sanitizedNamespace.isBlank() ? "" : "-") + sanitizedName;

    String tableName =
        this.tableNamePrefix + (this.tableNamePrefix.isBlank() ? "" : "-") + bqQualifiedFullName;
    return this.projectName + ":" + this.datasetName + "." + tableName;
  }

  /**
   * A destination that combines the table spec and the Avro schema.
   *
   * <p>The {@link #equals} and {@link #hashCode} methods are based on the table spec only. This
   * allows BigQueryIO to reuse streams when the schema of a destination table changes.
   */
  public static class AvroSchemaDestination implements Serializable {
    private final String tableSpec;
    private final String schemaString;

    public AvroSchemaDestination(String tableSpec, String schemaString) {
      this.tableSpec = tableSpec;
      this.schemaString = schemaString;
    }

    @Override
    public boolean equals(Object o) {
      if (this == o) {
        return true;
      }
      if (o == null || getClass() != o.getClass()) {
        return false;
      }
      AvroSchemaDestination that = (AvroSchemaDestination) o;
      return tableSpec.equals(that.tableSpec);
    }

    @Override
    public int hashCode() {
      return Objects.hash(tableSpec);
    }
  }
}
