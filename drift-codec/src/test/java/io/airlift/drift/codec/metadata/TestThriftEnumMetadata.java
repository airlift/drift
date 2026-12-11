/*
 * Copyright (C) 2012 ${project.organization.name}
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package io.airlift.drift.codec.metadata;

import com.google.common.collect.ImmutableMap;
import io.airlift.drift.annotations.ThriftEnum;
import io.airlift.drift.annotations.ThriftEnumUnknownValue;
import io.airlift.drift.annotations.ThriftEnumValue;
import io.airlift.drift.codec.Letter;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.airlift.drift.codec.metadata.ThriftEnumMetadataBuilder.thriftEnumMetadata;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestThriftEnumMetadata
{
    @Test
    public void testValid()
    {
        ThriftEnumMetadata<Letter> metadata = thriftEnumMetadata(Letter.class);
        assertThat(metadata.getEnumClass()).isEqualTo(Letter.class);
        assertThat(metadata.getEnumName()).isEqualTo("Letter");
        assertThat(metadata.getByEnumConstant())
                .isEqualTo(ImmutableMap.<Letter, Integer>builder()
                        .put(Letter.A, 65)
                        .put(Letter.B, 66)
                        .put(Letter.C, 67)
                        .put(Letter.D, 68)
                        .put(Letter.UNKNOWN, -1)
                        .build());
        assertThat(metadata.getByEnumValue())
                .isEqualTo(ImmutableMap.<Integer, Letter>builder()
                        .put(65, Letter.A)
                        .put(66, Letter.B)
                        .put(67, Letter.C)
                        .put(68, Letter.D)
                        .put(-1, Letter.UNKNOWN)
                        .build());
        assertThat(metadata.getUnknownEnumConstant()).isEqualTo(Optional.of(Letter.UNKNOWN));
    }

    @Test
    public void testMissingEnumAnnotation()
    {
        assertThatThrownBy(() -> thriftEnumMetadata(MissingEnumAnnotation.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageMatching("Enum class .*MissingEnumAnnotation is not annotated with @ThriftEnum");
    }

    @Test
    public void testMissingValueMethod()
    {
        assertThatThrownBy(() -> thriftEnumMetadata(MissingValueMethod.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageMatching("Enum class .*MissingValueMethod must have a method annotated with @ThriftEnumValue");
    }

    @Test
    public void testMultipleValueMethods()
    {
        assertThatThrownBy(() -> thriftEnumMetadata(MultipleValueMethods.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageMatching("Enum class .*MultipleValueMethods has multiple methods annotated with @ThriftEnumValue");
    }

    @Test
    public void testDuplicateValues()
    {
        assertThatThrownBy(() -> thriftEnumMetadata(DuplicateValues.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageMatching("Enum class .*DuplicateValues returned duplicate enum values: 42");
    }

    @Test
    public void testMultipleUnknownValues()
    {
        assertThatThrownBy(() -> thriftEnumMetadata(MultipleUnknownValues.class))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageMatching("Enum class .*MultipleUnknownValues has multiple constants annotated with @ThriftEnumUnknownValue");
    }

    public enum MissingEnumAnnotation
    {
        FOO;

        @ThriftEnumValue
        public int value()
        {
            return 42;
        }
    }

    @ThriftEnum
    public enum MissingValueMethod
    {
        FOO
    }

    @ThriftEnum
    public enum MultipleValueMethods
    {
        FOO;

        @ThriftEnumValue
        public int value1()
        {
            return 1;
        }

        @ThriftEnumValue
        public int value2()
        {
            return 2;
        }
    }

    @ThriftEnum
    public enum DuplicateValues
    {
        FOO, BAR;

        @ThriftEnumValue
        public int value()
        {
            return 42;
        }
    }

    @ThriftEnum
    public enum MultipleUnknownValues
    {
        @ThriftEnumUnknownValue
        FOO,
        @ThriftEnumUnknownValue
        BAR;

        @ThriftEnumValue
        public int value()
        {
            return this.ordinal();
        }
    }
}
