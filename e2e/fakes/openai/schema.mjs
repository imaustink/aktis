// A JSON Schema validator for the subset OpenAI's strict structured outputs
// accept: object/string/boolean/number/integer/array, properties, required,
// enum, additionalProperties: false, items.
//
// The fake checks every answer it gives against the schema the REQUEST sent,
// not against a copy of it: a policy that drifted from a schema the engine
// changed fails here, naming the field, instead of handing the engine an
// answer the real API could never have produced.

/** @returns {string[]} every violation, as "path: problem"; empty when valid. */
export function validate(schema, value, path = "$") {
  if (!schema || typeof schema !== "object") return [];
  const errors = [];

  if (Array.isArray(schema.enum) && !schema.enum.some((e) => e === value)) {
    errors.push(`${path}: ${JSON.stringify(value)} is not one of ${JSON.stringify(schema.enum)}`);
  }

  const types = Array.isArray(schema.type) ? schema.type : schema.type ? [schema.type] : [];
  if (types.length > 0 && !types.some((t) => isType(t, value))) {
    errors.push(`${path}: expected ${types.join("|")}, got ${describe(value)}`);
    return errors;
  }

  if (isType("object", value)) {
    const props = schema.properties ?? {};
    for (const key of schema.required ?? []) {
      if (!(key in value)) errors.push(`${path}: missing required "${key}"`);
    }
    for (const [key, v] of Object.entries(value)) {
      if (key in props) errors.push(...validate(props[key], v, `${path}.${key}`));
      else if (schema.additionalProperties === false) errors.push(`${path}: unexpected property "${key}"`);
    }
  }

  if (Array.isArray(value) && schema.items) {
    value.forEach((item, i) => errors.push(...validate(schema.items, item, `${path}[${i}]`)));
  }

  return errors;
}

function isType(type, value) {
  switch (type) {
    case "object":
      return value !== null && typeof value === "object" && !Array.isArray(value);
    case "array":
      return Array.isArray(value);
    case "string":
      return typeof value === "string";
    case "boolean":
      return typeof value === "boolean";
    case "number":
      return typeof value === "number";
    case "integer":
      return Number.isInteger(value);
    case "null":
      return value === null;
    default:
      return true;
  }
}

function describe(value) {
  if (value === null) return "null";
  if (Array.isArray(value)) return "array";
  return typeof value;
}
