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

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.pulsar.client.api.MessageId;
import org.apache.pulsar.client.api.v5.Checkpoint;
import org.apache.pulsar.client.impl.BatchMessageIdImpl;
import org.apache.pulsar.client.impl.MessageIdImpl;

/**
 * Writes checkpoint_vectors.json, the Checkpoint codec fixtures of the Go V5 client, from Java V5's
 * CheckpointV5, in both directions.
 *
 * <p>"javaEncoded" holds checkpoints that Java encodes: Go must decode each to the kind and
 * positions listed. "goEncoded" holds the bytes that Go's Checkpoint.Bytes writes for the
 * checkpoints built below, copied from the Go side; Java decodes each and reports whether the
 * result equals the checkpoint built here (the same sentinel, or the same position map). "malformed"
 * holds inputs that Java rejects, with its error; Go must reject them too.
 *
 * <p>Run it with JDK 21 against a Pulsar build (pulsar-client-v5, pulsar-client-original,
 * pulsar-client-api, pulsar-client-api-v5 and pulsar-common jars, plus netty-buffer and
 * netty-common):
 * <pre>
 * javac -cp "$CP" -d /tmp/vectors CheckpointVectors.java
 * java -cp "/tmp/vectors:$CP" CheckpointVectors > checkpoint_vectors.json
 * </pre>
 */
public class CheckpointVectors {
    private static final String CHECKPOINT = "org.apache.pulsar.client.impl.v5.CheckpointV5";

    public static void main(String[] args) throws Exception {
        Class<?> cls = Class.forName(CHECKPOINT);
        Constructor<?> ctor = cls.getDeclaredConstructor(Map.class);
        ctor.setAccessible(true);
        Method latestOf = cls.getDeclaredMethod("latestOf", java.util.Collection.class);
        latestOf.setAccessible(true);
        Method fromByteArray = cls.getDeclaredMethod("fromByteArray", byte[].class);
        fromByteArray.setAccessible(true);
        Method segmentPositions = cls.getDeclaredMethod("segmentPositions");
        segmentPositions.setAccessible(true);
        Object earliest = field(cls, "EARLIEST");
        Object latest = field(cls, "LATEST");

        StringBuilder sb = new StringBuilder("{\n  \"javaEncoded\": [\n");
        // A Java consumer of a segment topic, which is not partitioned, sets partition -1. A legacy
        // segment wraps a partition of a partitioned topic, here partition 2.
        Object[][] javaEncoded = {
            {"earliest", earliest},
            {"latest", latest},
            {"empty", ctor.newInstance(Map.of())},
            {"segment", ctor.newInstance(Map.of(3L, new MessageIdImpl(10, 20, -1)))},
            {"batched segment", ctor.newInstance(Map.of(3L, new BatchMessageIdImpl(10, 21, -1, 4, 8, null)))},
            {"three segments", ctor.newInstance(Map.of(
                    3L, new MessageIdImpl(10, 20, -1),
                    7L, new BatchMessageIdImpl(11, 5, -1, 2, 4, null),
                    9L, new MessageIdImpl(12, 1, 2)))},
            {"latestOf", latestOf.invoke(null, List.of(1L, 2L))},
            {"earliest id", ctor.newInstance(Map.of(5L, MessageId.earliest))},
            {"entry unset", ctor.newInstance(Map.of(6L, new MessageIdImpl(10, -1, -1)))},
        };
        for (int i = 0; i < javaEncoded.length; i++) {
            Object cp = javaEncoded[i][1];
            String kind = cp == earliest ? "earliest" : cp == latest ? "latest" : "positions";
            byte[] bytes = ((Checkpoint) cp).toByteArray();
            sb.append("    {\"name\": \"").append(javaEncoded[i][0])
                    .append("\", \"hex\": \"").append(HexFormat.of().formatHex(bytes))
                    .append("\", \"kind\": \"").append(kind)
                    .append("\", \"positions\": ")
                    .append(kind.equals("positions") ? vectorJson(cast(segmentPositions.invoke(cp))) : "{}")
                    .append("}").append(i + 1 < javaEncoded.length ? ",\n" : "\n");
        }
        sb.append("  ],\n  \"goEncoded\": [\n");
        // The bytes that Go's Checkpoint.Bytes writes, sorted by segment id; Go's segment readers set
        // partition 0.
        Object[][] goEncoded = {
            {"earliest", "01", earliest},
            {"latest", "02", latest},
            {"empty", "0000000000", ctor.newInstance(Map.of())},
            {"single", "0000000001000000000000000300000013080a1014180020ffffffffffffffffff013000",
                ctor.newInstance(Map.of(3L, new MessageIdImpl(10, 20, 0)))},
            {"batched", "000000000100000000000000030000000a080a1015180020043000",
                ctor.newInstance(Map.of(3L, new BatchMessageIdImpl(10, 21, 0, 4)))},
            {"three", "0000000003000000000000000300000013080a1014180020ffffffffffffffffff0130000000000000000007"
                + "00000013080b1005180020ffffffffffffffffff01300000000000000000090000000a080c1001180020023000",
                ctor.newInstance(Map.of(
                        3L, new MessageIdImpl(10, 20, 0),
                        7L, new MessageIdImpl(11, 5, 0),
                        9L, new BatchMessageIdImpl(12, 1, 0, 2)))},
            {"latestOf", "000000000200000000000000010000002c08ffffffffffffffff7f10ffffffffffffffff7f18ffffffffffff"
                + "ffffff0120ffffffffffffffffff01300000000000000000020000002c08ffffffffffffffff7f10ffffffffffffffff"
                + "7f18ffffffffffffffffff0120ffffffffffffffffff013000",
                ctor.newInstance(Map.of(1L, MessageId.latest, 2L, MessageId.latest))},
            {"earliest id", "000000000100000000000000050000002e08ffffffffffffffffff0110ffffffffffffffffff0118ffffff"
                + "ffffffffffff0120ffffffffffffffffff013000",
                ctor.newInstance(Map.of(5L, MessageId.earliest))},
            {"entry unset", "000000000100000000000000060000001c080a10ffffffffffffffffff01180020ffffffffffffffffff"
                + "013000",
                ctor.newInstance(Map.of(6L, new MessageIdImpl(10, -1, 0)))},
        };
        for (int i = 0; i < goEncoded.length; i++) {
            String hex = (String) goEncoded[i][1];
            Object want = goEncoded[i][2];
            Object got = fromByteArray.invoke(null, (Object) HexFormat.of().parseHex(hex));
            boolean equal;
            if (want == earliest || want == latest) {
                equal = got == want;
            } else {
                equal = got.getClass() == want.getClass()
                        && segmentPositions.invoke(want).equals(segmentPositions.invoke(got));
            }
            sb.append("    {\"name\": \"").append(goEncoded[i][0]).append("\", \"hex\": \"").append(hex)
                    .append("\", \"equal\": ").append(equal)
                    .append("}").append(i + 1 < goEncoded.length ? ",\n" : "\n");
        }
        sb.append("  ],\n  \"malformed\": [\n");
        String[][] malformed = {
            {"empty", ""},
            {"unknown type", "09"},
            {"no count", "00"},
            {"truncated count", "00000000"},
            {"count without data", "0000000001"},
            {"negative count", "00ffffffff"},
            {"huge count", "007fffffff"},
            {"truncated entry id", "0000000001000000"},
            {"negative length", "00000000010000000000000003ffffffff"},
            {"length too large", "0000000001000000000000000300000064080a1014180020ffffffffffffffffff013000"},
            {"undecodable id", "0000000001000000000000000300000002dead"},
        };
        for (int i = 0; i < malformed.length; i++) {
            String error;
            try {
                fromByteArray.invoke(null, (Object) HexFormat.of().parseHex(malformed[i][1]));
                throw new IllegalStateException("Java accepts the malformed vector " + malformed[i][0]);
            } catch (InvocationTargetException e) {
                Throwable cause = e.getCause();
                error = cause.getClass().getSimpleName() + ": " + cause.getMessage();
            }
            sb.append("    {\"name\": \"").append(malformed[i][0]).append("\", \"hex\": \"").append(malformed[i][1])
                    .append("\", \"javaError\": ").append(quote(error))
                    .append("}").append(i + 1 < malformed.length ? ",\n" : "\n");
        }
        sb.append("  ]\n}");
        System.out.println(sb);
    }

    private static Object field(Class<?> cls, String name) throws Exception {
        java.lang.reflect.Field f = cls.getDeclaredField(name);
        f.setAccessible(true);
        return f.get(null);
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

    private static String quote(String s) {
        return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}
