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

import java.nio.charset.StandardCharsets;
import org.apache.pulsar.common.scalable.ScalableTopicHashing;
import org.apache.pulsar.common.util.Murmur3_32Hash;

public class RoutingVectors {
    public static void main(String[] args) {
        // "b" and "user-1" route to partition 0 (mod3 == 0), so the vectors cover all three partitions.
        String[] keys = {"a", "hello", "key-1", "order-42", "测试", "The quick brown fox jumps over the lazy dog",
            "b", "user-1"};
        StringBuilder sb = new StringBuilder("[\n");
        for (int i = 0; i < keys.length; i++) {
            byte[] b = keys[i].getBytes(StandardCharsets.UTF_8);
            int raw = ScalableTopicHashing.murmur(b);
            int seg = ScalableTopicHashing.segmentHash(raw);
            int bucket = ScalableTopicHashing.entryBucketHash(raw);
            int masked = Murmur3_32Hash.getInstance().makeHash(b);
            int mod3 = masked % 3;
            if (mod3 < 0) {
                mod3 += 3;
            }
            sb.append(String.format(
                    "  {\"key\": \"%s\", \"raw\": %d, \"segmentHash\": %d, \"bucketHash\": %d, \"masked\": %d, \"mod3\": %d}%s%n",
                    keys[i], Integer.toUnsignedLong(raw), seg, bucket, masked, mod3, i + 1 < keys.length ? "," : ""));
        }
        sb.append("]");
        System.out.println(sb);
    }
}
