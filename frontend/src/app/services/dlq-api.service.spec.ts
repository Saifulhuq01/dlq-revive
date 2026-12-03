import { formatLabel, isTransformable, apiErrorMessage } from './dlq-api.service';

describe('value format helpers', () => {
  it('labels non-text formats with the schema id', () => {
    expect(formatLabel({ valueFormat: 'AVRO', valueSchemaId: 7 })).toBe('Avro #7');
    expect(formatLabel({ valueFormat: 'JSON_SCHEMA', valueSchemaId: 3 })).toBe('JSON Schema #3');
    expect(formatLabel({ valueFormat: 'PROTOBUF', valueSchemaId: null })).toBe('Protobuf');
    expect(formatLabel({ valueFormat: 'BINARY' })).toBe('binary · base64');
    expect(formatLabel({ valueFormat: 'NULL' })).toBe('tombstone');
    expect(formatLabel({ valueFormat: 'TEXT' })).toBeNull();
    expect(formatLabel({})).toBeNull();
  });

  it('only text, Avro and JSON Schema values can be transformed', () => {
    expect(isTransformable({ valueFormat: 'TEXT' })).toBe(true);
    expect(isTransformable({ valueFormat: 'AVRO' })).toBe(true);
    expect(isTransformable({ valueFormat: 'JSON_SCHEMA' })).toBe(true);
    expect(isTransformable({})).toBe(true);
    expect(isTransformable({ valueFormat: 'PROTOBUF' })).toBe(false);
    expect(isTransformable({ valueFormat: 'BINARY' })).toBe(false);
    expect(isTransformable({ valueFormat: 'NULL' })).toBe(false);
  });

  it('reads the problem detail from API errors', () => {
    expect(apiErrorMessage({ status: 0 })).toContain('Cannot reach');
    expect(apiErrorMessage({ status: 400, error: { detail: 'bad' } })).toBe('bad');
  });
});
