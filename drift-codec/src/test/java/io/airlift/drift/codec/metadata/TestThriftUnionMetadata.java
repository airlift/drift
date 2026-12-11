/*
 * Copyright (C) 2012 Facebook, Inc.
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

import io.airlift.drift.codec.UnionBean;
import io.airlift.drift.codec.UnionBuilder;
import io.airlift.drift.codec.UnionConstructor;
import io.airlift.drift.codec.UnionField;
import io.airlift.drift.codec.UnionMethod;
import io.airlift.drift.codec.metadata.ThriftStructMetadata.MetadataType;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.fail;

public class TestThriftUnionMetadata
{
    @Test
    public void testField()
    {
        ThriftStructMetadata metadata = testMetadataBuild(UnionField.class, 0, 0);

        verifyFieldInjection(metadata, 1, "stringValue");
        verifyFieldExtraction(metadata, 1, "stringValue");
        verifyFieldInjection(metadata, 2, "longValue");
        verifyFieldExtraction(metadata, 2, "longValue");
        verifyFieldInjection(metadata, 3, "fruitValue");
        verifyFieldExtraction(metadata, 3, "fruitValue");
    }

    @Test
    public void testBean()
    {
        ThriftStructMetadata metadata = testMetadataBuild(UnionBean.class, 0, 3);
        verifyParameterInjection(metadata, 1, "stringValue", 0);
        verifyMethodExtraction(metadata, 1, "stringValue", "getStringValue");
        verifyParameterInjection(metadata, 2, "longValue", 0);
        verifyMethodExtraction(metadata, 2, "longValue", "getLongValue");
        verifyParameterInjection(metadata, 3, "fruitValue", 0);
        verifyMethodExtraction(metadata, 3, "fruitValue", "getFruitValue");
    }

    @Test
    public void testConstructor()
    {
        ThriftStructMetadata metadata = testMetadataBuild(UnionConstructor.class, 1, 0);
        verifyParameterInjection(metadata, 1, "stringValue", 0);
        verifyMethodExtraction(metadata, 1, "stringValue", "getStringValue");
        verifyParameterInjection(metadata, 2, "longValue", 0);
        verifyMethodExtraction(metadata, 2, "longValue", "getLongValue");
        verifyParameterInjection(metadata, 3, "fruitValue", 0);
        verifyMethodExtraction(metadata, 3, "fruitValue", "getFruitValue");
    }

    @Test
    public void testMethod()
    {
        try {
            testMetadataBuild(UnionMethod.class, 0, 1);
            fail();
        }
        catch (MetadataErrorException e) {
            assertThat(1).isEqualTo(e.getSuppressed().length);
            assertThat(e.getSuppressed()[0].getClass()).isEqualTo(MetadataErrorException.class);
            assertThat(e.getSuppressed()[0].getMessage())
                    .contains("setData is not a supported getter or setter");
        }
    }

    @Test
    public void testBuilder()
    {
        ThriftStructMetadata metadata = testMetadataBuild(UnionBuilder.class, 0, 3);
        verifyParameterInjection(metadata, 1, "stringValue", 0);
        verifyMethodExtraction(metadata, 1, "stringValue", "getStringValue");
        verifyParameterInjection(metadata, 2, "longValue", 0);
        verifyMethodExtraction(metadata, 2, "longValue", "getLongValue");
        verifyParameterInjection(metadata, 3, "fruitValue", 0);
        verifyMethodExtraction(metadata, 3, "fruitValue", "getFruitValue");
    }

    private void verifyFieldInjection(ThriftStructMetadata metadata, int id, String name)
    {
        ThriftInjection injection = metadata.getField(id).getInjections().get(0);
        assertThat(injection).isNotNull().isInstanceOf(ThriftFieldInjection.class);
        ThriftFieldInjection fieldInjection = (ThriftFieldInjection) injection;
        assertThat(fieldInjection.getField().getName()).isEqualTo(name);
    }

    private void verifyFieldExtraction(ThriftStructMetadata metadata, int id, String name)
    {
        assertThat(metadata.getField(id).getExtraction().isPresent()).isTrue();
        ThriftExtraction extraction = metadata.getField(id).getExtraction().get();
        assertThat(extraction).isInstanceOf(ThriftFieldExtractor.class);
        ThriftFieldExtractor fieldExtractor = (ThriftFieldExtractor) extraction;
        assertThat(fieldExtractor.getField().getName()).isEqualTo(name);
    }

    private void verifyParameterInjection(ThriftStructMetadata metadata, int id, String name, int parameterIndex)
    {
        ThriftInjection injection = metadata.getField(id).getInjections().get(0);
        assertThat(injection).isNotNull().isInstanceOf(ThriftParameterInjection.class);
        ThriftParameterInjection parameterInjection = (ThriftParameterInjection) injection;
        assertThat(parameterInjection.getId()).isEqualTo((short) id);
        assertThat(parameterInjection.getName()).isEqualTo(name);
        assertThat(parameterInjection.getParameterIndex()).isEqualTo(parameterIndex);
    }

    private void verifyMethodExtraction(ThriftStructMetadata metadata, int id, String name, String methodName)
    {
        assertThat(metadata.getField(id).getExtraction().isPresent()).isTrue();
        ThriftExtraction extraction = metadata.getField(id).getExtraction().get();
        assertThat(extraction).isInstanceOf(ThriftMethodExtractor.class);
        ThriftMethodExtractor methodExtractor = (ThriftMethodExtractor) extraction;
        assertThat(methodExtractor.getMethod().getName()).isEqualTo(methodName);
        assertThat(methodExtractor.getName()).isEqualTo(name);
    }

    private ThriftStructMetadata testMetadataBuild(Class<?> structClass, int expectedConstructorParameters, int expectedMethodInjections)
    {
        ThriftCatalog catalog = new ThriftCatalog();
        ThriftUnionMetadataBuilder builder = new ThriftUnionMetadataBuilder(catalog, structClass);
        assertThat(builder).isNotNull();

        assertThat(builder.getMetadataErrors()).isNotNull();
        builder.getMetadataErrors().throwIfHasErrors();
        assertThat(builder.getMetadataErrors().getWarnings().size()).isEqualTo(0);

        ThriftStructMetadata metadata = builder.build();
        assertThat(metadata).isNotNull();
        assertThat(MetadataType.UNION).isEqualTo(metadata.getMetadataType());

        verifyField(metadata, 1, "stringValue");
        verifyField(metadata, 2, "longValue");
        verifyField(metadata, 3, "fruitValue");

        if (expectedConstructorParameters == 0) {
            assertThat(metadata.getConstructorInjection().isPresent()).isTrue();
            ThriftConstructorInjection constructorInjection = metadata.getConstructorInjection().get();
            assertThat(constructorInjection.getParameters().size()).isEqualTo(0);
        }
        else {
            for (ThriftFieldMetadata fieldMetadata : metadata.getFields(FieldKind.THRIFT_FIELD)) {
                assertThat(fieldMetadata.getConstructorInjection().isPresent()).isTrue();
                assertThat(fieldMetadata.getConstructorInjection().get().getParameters().size())
                        .isEqualTo(expectedConstructorParameters);
            }
        }

        assertThat(metadata.getMethodInjections().size()).isEqualTo(expectedMethodInjections);

        return metadata;
    }

    private <T> void verifyField(ThriftStructMetadata metadata, int id, String name)
    {
        ThriftFieldMetadata metadataField = metadata.getField(id);
        assertThat(metadataField).describedAs("metadataField is null").isNotNull();
        assertThat(metadataField.getId()).isEqualTo((short) id);
        assertThat(metadataField.getName()).isEqualTo(name);
        assertThat(metadataField.isReadOnly()).isFalse();
        assertThat(metadataField.isWriteOnly()).isFalse();

        assertThat(metadataField.getExtraction().isPresent()).isTrue();
        ThriftExtraction extraction = metadataField.getExtraction().get();
        assertThat(extraction.getId()).isEqualTo((short) id);
        assertThat(extraction.getName()).isEqualTo(name);

        assertThat(metadataField.getInjections()).isNotNull();
        assertThat(metadataField.getInjections().size()).isEqualTo(1);
        ThriftInjection injection = metadataField.getInjections().get(0);
        assertThat(injection.getId()).isEqualTo((short) id);
        assertThat(injection.getName()).isEqualTo(name);
    }
}
