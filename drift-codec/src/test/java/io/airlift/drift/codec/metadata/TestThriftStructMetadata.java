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

import io.airlift.drift.codec.BonkBean;
import io.airlift.drift.codec.BonkBuilder;
import io.airlift.drift.codec.BonkConstructor;
import io.airlift.drift.codec.BonkField;
import io.airlift.drift.codec.BonkMethod;
import io.airlift.drift.codec.idlannotations.BeanWIthConflictingIdlAnnotationMapsForField;
import io.airlift.drift.codec.idlannotations.BeanWithMatchingIdlAnnotationsMapsForField;
import io.airlift.drift.codec.idlannotations.BeanWithOneIdlAnnotationMapForField;
import io.airlift.drift.codec.idlannotations.ExceptionWithIdlAnnotations;
import io.airlift.drift.codec.idlannotations.StructWithIdlAnnotations;
import io.airlift.drift.codec.idlannotations.UnionWithIdlAnnotations;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Type;
import java.util.Map;

import static io.airlift.drift.codec.metadata.ThriftStructMetadata.MetadataType.STRUCT;
import static io.airlift.drift.codec.metadata.ThriftStructMetadata.MetadataType.UNION;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

public class TestThriftStructMetadata
{
    @Test
    public void testField()
            throws Exception
    {
        ThriftStructMetadata metadata = testStructMetadataBuild(BonkField.class, 0, 0);

        verifyFieldInjection(metadata, 1, "message");
        verifyFieldExtraction(metadata, 1, "message");
        verifyFieldInjection(metadata, 2, "type");
        verifyFieldExtraction(metadata, 2, "type");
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

    @Test
    public void testBean()
            throws Exception
    {
        ThriftStructMetadata metadata = testStructMetadataBuild(BonkBean.class, 0, 2);
        verifyParameterInjection(metadata, 1, "message", 0);
        verifyMethodExtraction(metadata, 1, "message", "getMessage");
        verifyParameterInjection(metadata, 2, "type", 0);
        verifyMethodExtraction(metadata, 2, "type", "getType");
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

    @Test
    public void testConstructor()
            throws Exception
    {
        ThriftStructMetadata metadata = testStructMetadataBuild(BonkConstructor.class, 2, 0);
        verifyParameterInjection(metadata, 1, "message", 0);
        verifyMethodExtraction(metadata, 1, "message", "getMessage");
        verifyParameterInjection(metadata, 2, "type", 1);
        verifyMethodExtraction(metadata, 2, "type", "getType");
    }

    @Test
    public void testMethod()
            throws Exception
    {
        ThriftStructMetadata metadata = testStructMetadataBuild(BonkMethod.class, 0, 1);
        verifyParameterInjection(metadata, 1, "message", 0);
        verifyMethodExtraction(metadata, 1, "message", "getMessage");
        verifyParameterInjection(metadata, 2, "type", 1);
        verifyMethodExtraction(metadata, 2, "type", "getType");
    }

    @Test
    public void testBuilder()
            throws Exception
    {
        ThriftStructMetadata metadata = testStructMetadataBuild(BonkBuilder.class, 0, 2);
        verifyParameterInjection(metadata, 1, "message", 0);
        verifyMethodExtraction(metadata, 1, "message", "getMessage");
        verifyParameterInjection(metadata, 2, "type", 0);
        verifyMethodExtraction(metadata, 2, "type", "getType");
    }

    @Test
    public void testFieldWithOneIdlAnnotationMap()
            throws Exception
    {
        // Single field with IDL annotation map on getter, but not on setter: should be okay
        ThriftStructMetadata metadata = testStructMetadataBuild(BeanWithOneIdlAnnotationMapForField.class, 0, 1);
        Map<String, String> idlAnnotations = metadata.getField(2).getIdlAnnotations();
        assertThat(idlAnnotations.size()).isEqualTo(2);
        assertThat(idlAnnotations.get("testkey1")).isEqualTo("testvalue1");
        assertThat(idlAnnotations.get("testkey2")).isEqualTo("testvalue2");
    }

    @Test
    public void testFieldWithMatchingIdlAnnotationMaps()
            throws Exception
    {
        // Single field with matching IDL annotation maps on setter vs getter: should be okay
        ThriftStructMetadata metadata = testStructMetadataBuild(BeanWithMatchingIdlAnnotationsMapsForField.class, 0, 1);
        Map<String, String> idlAnnotations = metadata.getField(2).getIdlAnnotations();
        assertThat(idlAnnotations.size()).isEqualTo(2);
        assertThat(idlAnnotations.get("testkey1")).isEqualTo("testvalue1");
        assertThat(idlAnnotations.get("testkey2")).isEqualTo("testvalue2");
    }

    @Test
    public void testFieldWithConflictingIdlAnnotationMap()
    {
        // Single field with conflicting IDL annotation maps on setter vs getter: should fail
        assertThatThrownBy(() -> testStructMetadataBuild(BeanWIthConflictingIdlAnnotationMapsForField.class, 0, 1))
                .isInstanceOf(MetadataErrorException.class);
    }

    @Test
    public void testStructWithIdlAnnotationsMap()
            throws Exception
    {
        ThriftStructMetadata metadata = testStructMetadataBuild(StructWithIdlAnnotations.class, 0, 0);
        Map<String, String> idlAnnotations = metadata.getIdlAnnotations();
        assertThat(idlAnnotations.size()).isEqualTo(2);
        assertThat(idlAnnotations.get("testkey1")).isEqualTo("testvalue1");
        assertThat(idlAnnotations.get("testkey2")).isEqualTo("testvalue2");
    }

    @Test
    public void testUnionWithIdlAnnotationsMap()
            throws Exception
    {
        ThriftStructMetadata metadata = testUnionMetadataBuild(UnionWithIdlAnnotations.class, 0, 2);
        Map<String, String> idlAnnotations = metadata.getIdlAnnotations();
        assertThat(idlAnnotations.size()).isEqualTo(2);
        assertThat(idlAnnotations.get("testkey1")).isEqualTo("testvalue1");
        assertThat(idlAnnotations.get("testkey2")).isEqualTo("testvalue2");
    }

    @Test
    public void testExceptionWithIdlAnnotationsMap()
            throws Exception
    {
        ThriftStructMetadata metadata = testStructMetadataBuild(ExceptionWithIdlAnnotations.class, 2, 0);
        Map<String, String> idlAnnotations = metadata.getIdlAnnotations();
        assertThat(idlAnnotations.size()).isEqualTo(1);
        assertThat(idlAnnotations.get("message")).isEqualTo("message");
    }

    private ThriftStructMetadata testStructMetadataBuild(Class<?> structClass, int expectedConstructorParameters, int expectedMethodInjections)
            throws Exception
    {
        return testMetadataBuild(
                ThriftStructMetadataBuilder.class,
                structClass,
                expectedConstructorParameters,
                expectedMethodInjections);
    }

    private ThriftStructMetadata testUnionMetadataBuild(Class<?> structClass, int expectedConstructorParameters, int expectedMethodInjections)
            throws Exception
    {
        return testMetadataBuild(
                ThriftUnionMetadataBuilder.class,
                structClass,
                expectedConstructorParameters,
                expectedMethodInjections);
    }

    private <T extends AbstractThriftMetadataBuilder> ThriftStructMetadata testMetadataBuild(
            Class<T> metadataBuilderType,
            Class<?> structClass,
            int expectedConstructorParameters,
            int expectedMethodInjections)
            throws Exception
    {
        ThriftStructMetadata metadata = buildMetadata(structClass, metadataBuilderType);
        assertThat(metadata).isNotNull();
        assertThat(UNION == metadata.getMetadataType() || STRUCT == metadata.getMetadataType()).isTrue();

        verifyField(metadata, 1, "message");
        verifyField(metadata, 2, "type");

        ThriftConstructorInjection constructorInjection = metadata.getConstructorInjection().get();
        assertThat(constructorInjection).isNotNull();
        assertThat(constructorInjection.getParameters().size()).isEqualTo(expectedConstructorParameters);

        assertThat(metadata.getMethodInjections().size()).isEqualTo(expectedMethodInjections);

        return metadata;
    }

    private <T extends AbstractThriftMetadataBuilder> ThriftStructMetadata buildMetadata(Class<?> structClass, Class<T> metadataBuilderType)
            throws Exception
    {
        ThriftCatalog catalog = new ThriftCatalog();
        AbstractThriftMetadataBuilder builder =
                metadataBuilderType.getConstructor(ThriftCatalog.class, Type.class)
                        .newInstance(catalog, structClass);
        assertThat(builder).isNotNull();

        assertThat(builder.getMetadataErrors()).isNotNull();
        builder.getMetadataErrors().throwIfHasErrors();
        assertThat(builder.getMetadataErrors().getWarnings().size()).isEqualTo(0);

        return builder.build();
    }

    private void verifyField(ThriftStructMetadata metadata, int id, String name)
    {
        ThriftFieldMetadata messageField = metadata.getField(id);
        assertThat(messageField).describedAs("field '" + name + "' is null").isNotNull();
        assertThat(messageField.getId()).isEqualTo((short) id);
        assertThat(messageField.getName()).isEqualTo(name);
        assertThat(messageField.isReadOnly()).isFalse();
        assertThat(messageField.isWriteOnly()).isFalse();

        assertThat(messageField.getExtraction().isPresent()).isTrue();
        ThriftExtraction extraction = messageField.getExtraction().get();
        assertThat(extraction.getId()).isEqualTo((short) id);
        assertThat(extraction.getName()).isEqualTo(name);

        assertThat(messageField.getInjections()).isNotNull();
        assertThat(messageField.getInjections().size()).isEqualTo(1);
        ThriftInjection injection = messageField.getInjections().get(0);
        assertThat(injection.getId()).isEqualTo((short) id);
        assertThat(injection.getName()).isEqualTo(name);
    }
}
