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

import java.lang.reflect.Method;
import java.util.HexFormat;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;
import org.apache.pulsar.client.impl.v5.MessageIdV5;

/**
 * Writes message_id_vectors.json, the MessageID codec fixtures of the Go V5 client, from Java V5's
 * MessageIdV5, in both directions.
 *
 * <p>"javaEncoded" holds ids that Java encodes, as a Java V5 consumer returns them: Go must decode
 * each to the fields listed. "goEncoded" holds the bytes that Go's MessageID.Bytes writes for the
 * ids built below, copied from the Go side; Java decodes each and reports whether the result equals
 * the id built here, with the same position vector, parent topic and cross-topic vector.
 *
 * <p>Run it with JDK 21 against a Pulsar build (pulsar-client-v5, pulsar-client-original,
 * pulsar-client-api, pulsar-client-api-v5 and pulsar-common jars, plus netty-buffer and
 * netty-common):
 * <pre>
 * javac -cp "$CP" -d /tmp/vectors MessageIdVectors.java
 * java -cp "/tmp/vectors:$CP" MessageIdVectors > message_id_vectors.json
 * </pre>
 */
public class MessageIdVectors {
    private static final String PARENT = "topic://public/default/a";

    public static void main(String[] args) throws Exception {
        StringBuilder sb = new StringBuilder("{\n  \"javaEncoded\": [\n");
        Object[][] javaEncoded = {
            // A Java consumer of a segment topic, which is not partitioned, sets partition -1.
            {"segment", new MessageIdV5(new MessageIdImpl(10, 20, -1), 3)},
            {"batched segment", new MessageIdV5(new BatchMessageIdImpl(10, 21, -1, 4, 8, null), 3)},
            // A legacy segment wraps a partition of a partitioned topic, here partition 2.
            {"legacy segment", new MessageIdV5(new MessageIdImpl(11, 1, 2), 2)},
            {"position vector", new MessageIdV5(new MessageIdImpl(12, 5, -1), 7,
                    Map.of(7L, new MessageIdImpl(12, 5, -1), 8L, new MessageIdImpl(13, 6, -1)))},
            {"multi-topic", new MessageIdV5(new MessageIdImpl(14, 1, -1), 1,
                    Map.of(1L, new MessageIdImpl(14, 1, -1)), PARENT,
                    Map.of(PARENT, Map.of(1L, new MessageIdImpl(14, 1, -1)),
                            "topic://public/default/b", Map.of(2L, new MessageIdImpl(15, 2, -1))))},
            {"earliest", new MessageIdV5(MessageId.earliest, -1)},
            {"latest", new MessageIdV5(MessageId.latest, -1)},
        };
        for (int i = 0; i < javaEncoded.length; i++) {
            MessageIdV5 id = (MessageIdV5) javaEncoded[i][1];
            sb.append("    {\"name\": \"").append(javaEncoded[i][0])
                    .append("\", \"hex\": \"").append(HexFormat.of().formatHex(id.toByteArray()))
                    .append("\", \"segment\": ").append(call(id, "segmentId"))
                    .append(", \"v4\": ").append(v4Json((MessageId) call(id, "v4MessageId")))
                    .append(", \"positions\": ").append(vectorJson(cast(call(id, "positionVector"))))
                    .append(", \"parentTopic\": ").append(quote((String) call(id, "parentTopic")))
                    .append(", \"multiTopic\": ").append(multiJson(cast(call(id, "multiTopicVector"))))
                    .append("}").append(i + 1 < javaEncoded.length ? ",\n" : "\n");
        }
        sb.append("  ],\n  \"goEncoded\": [\n");
        // The bytes that Go's MessageID.Bytes writes; Go's segment consumers set partition 0.
        Object[][] goEncoded = {
            {"plain", "000000000000000300000013080a1014180020ffffffffffffffffff01300000000000ffffffffffffffff",
                new MessageIdV5(new MessageIdImpl(10, 20, 0), 3)},
            {"batched", "00000000000000030000000a080a101518002004300000000000ffffffffffffffff",
                new MessageIdV5(new BatchMessageIdImpl(10, 21, 0, 4), 3)},
            {"vectors", "000000000000000700000013080c1005180020ffffffffffffffffff01300000000001000000000000000700"
                + "000013080c1005180020ffffffffffffffffff01300000000018746f7069633a2f2f7075626c69632f646566"
                + "61756c742f610000000100000018746f7069633a2f2f7075626c69632f64656661756c742f61000000010000"
                + "00000000000700000013080c1005180020ffffffffffffffffff013000",
                new MessageIdV5(new MessageIdImpl(12, 5, 0), 7, Map.of(7L, new MessageIdImpl(12, 5, 0)), PARENT,
                        Map.of(PARENT, Map.of(7L, new MessageIdImpl(12, 5, 0))))},
            {"earliest", "ffffffffffffffff0000002e08ffffffffffffffffff0110ffffffffffffffffff0118ffffffffffffffffff01"
                + "20ffffffffffffffffff01300000000000ffffffffffffffff",
                new MessageIdV5(MessageId.earliest, -1)},
            {"latest", "ffffffffffffffff0000002c08ffffffffffffffff7f10ffffffffffffffff7f18ffffffffffffffffff0120ff"
                + "ffffffffffffffff01300000000000ffffffffffffffff",
                new MessageIdV5(MessageId.latest, -1)},
        };
        Method fromByteArray = MessageIdV5.class.getDeclaredMethod("fromByteArray", byte[].class);
        fromByteArray.setAccessible(true);
        for (int i = 0; i < goEncoded.length; i++) {
            String hex = (String) goEncoded[i][1];
            MessageIdV5 want = (MessageIdV5) goEncoded[i][2];
            MessageIdV5 got = (MessageIdV5) fromByteArray.invoke(null, (Object) HexFormat.of().parseHex(hex));
            boolean equal = got.equals(want) && got.compareTo(want) == 0
                    && call(want, "positionVector").equals(call(got, "positionVector"))
                    && Objects.equals(call(want, "parentTopic"), call(got, "parentTopic"))
                    && Objects.equals(call(want, "multiTopicVector"), call(got, "multiTopicVector"));
            sb.append("    {\"name\": \"").append(goEncoded[i][0]).append("\", \"hex\": \"").append(hex)
                    .append("\", \"javaDecodesEqual\": ").append(equal)
                    .append("}").append(i + 1 < goEncoded.length ? ",\n" : "\n");
        }
        sb.append("  ]\n}");
        System.out.println(sb);
    }

    private static Object call(MessageIdV5 id, String accessor) throws Exception {
        Method m = MessageIdV5.class.getDeclaredMethod(accessor);
        m.setAccessible(true);
        return m.invoke(id);
    }

    @SuppressWarnings("unchecked")
    private static <T> T cast(Object o) {
        return (T) o;
    }

    private static String v4Json(MessageId id) {
        MessageIdImpl m = (MessageIdImpl) id;
        int batchIndex = -1;
        int batchSize = 0;
        if (m instanceof BatchMessageIdImpl b) {
            batchIndex = b.getBatchIndex();
            batchSize = b.getBatchSize();
        }
        return String.format("{\"ledger\": %d, \"entry\": %d, \"partition\": %d, \"batchIndex\": %d, \"batchSize\": %d}",
                m.getLedgerId(), m.getEntryId(), m.getPartitionIndex(), batchIndex, batchSize);
    }

    private static String vectorJson(Map<Long, MessageId> vector) {
        StringBuilder sb = new StringBuilder("{");
        String sep = "";
        for (Map.Entry<Long, MessageId> e : new TreeMap<>(vector).entrySet()) {
            sb.append(sep).append("\"").append(e.getKey()).append("\": ").append(v4Json(e.getValue()));
            sep = ", ";
        }
        return sb.append("}").toString();
    }

    private static String multiJson(Map<String, Map<Long, MessageId>> multi) {
        if (multi == null) {
            return "null";
        }
        StringBuilder sb = new StringBuilder("{");
        String sep = "";
        for (Map.Entry<String, Map<Long, MessageId>> e : new TreeMap<>(multi).entrySet()) {
            sb.append(sep).append(quote(e.getKey())).append(": ").append(vectorJson(e.getValue()));
            sep = ", ";
        }
        return sb.append("}").toString();
    }

    private static String quote(String s) {
        return s == null ? "null" : "\"" + s + "\"";
    }
}
