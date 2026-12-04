/**
 * Minimal ambient declaration for `typebox`, which Pi provides to extensions
 * at runtime (Pi maps the import to its own copy — see pi-coding-agent
 * docs/extensions.md "Available Imports"). Only the small surface pi-bridge
 * uses is declared here, so no npm dependency is needed for typechecking.
 * If this repo ever needs more of TypeBox, prefer adding the real devDependency.
 */
declare module "typebox" {
  export interface TSchema {
    [key: string]: unknown;
    type?: string;
    properties?: Record<string, unknown>;
    required?: string[];
    additionalProperties?: boolean;
  }
  export interface TObject extends TSchema {
    type: "object";
    properties: Record<string, TSchema>;
    required?: string[];
  }
  export const Type: {
    String(options?: { description?: string; minLength?: number; maxLength?: number }): TSchema;
    Optional<T extends TSchema>(schema: T): T;
    Object(properties: Record<string, TSchema>, options?: { additionalProperties?: boolean }): TObject;
  };
}
