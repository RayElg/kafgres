//! Record the owning role of each CDC mapping so the CDC worker renders mappings under
//! the owner's privileges rather than as the bootstrap superuser.

use crate::ddl::run_ddl;

pub fn init_220() {
    // No default while the column is added: this runs as a superuser, and a default would
    // make every mapping that predates the column the superuser's. Those stay NULL: they keep
    // rendering as a superuser, as they did, and can still be told apart to be given an owner.
    run_ddl(
        "ALTER TABLE kafgres_cdc_mappings ADD COLUMN IF NOT EXISTS owner regrole",
        "add cdc mapping owner column",
    );
    // Migrate databases created on an earlier commit where owner was text.
    run_ddl(
        "DO $$
         BEGIN
             IF EXISTS (
                 SELECT 1 FROM pg_catalog.pg_attribute
                  WHERE attrelid = 'kafgres_cdc_mappings'::regclass
                    AND attname = 'owner'
                    AND atttypid <> 'regrole'::regtype
                    AND NOT attisdropped
             ) THEN
                 ALTER TABLE kafgres_cdc_mappings ALTER COLUMN owner DROP DEFAULT;
                 ALTER TABLE kafgres_cdc_mappings ALTER COLUMN owner TYPE regrole USING owner::regrole;
             END IF;
         END $$",
        "migrate cdc mapping owner column to regrole",
    );
    // A build that added the column NOT NULL DEFAULT current_user has already stamped its
    // rows; those cannot be told apart, but new rows still need no NOT NULL.
    run_ddl(
        "ALTER TABLE kafgres_cdc_mappings ALTER COLUMN owner DROP NOT NULL",
        "allow an unset cdc mapping owner",
    );
    // Only new rows: SET DEFAULT does not touch existing ones.
    run_ddl(
        "ALTER TABLE kafgres_cdc_mappings ALTER COLUMN owner SET DEFAULT pg_catalog.quote_ident(current_user)::regrole",
        "default new cdc mappings to their creator",
    );

    run_ddl(
        "DO $$
         BEGIN
             IF NOT EXISTS (
                 SELECT 1 FROM pg_catalog.pg_constraint
                  WHERE conrelid = 'kafgres_cdc_mappings'::regclass
                    AND conname = 'kafgres_cdc_mappings_snapshot_check'
                    AND pg_catalog.pg_get_constraintdef(oid) LIKE '%failed%'
             ) THEN
                 ALTER TABLE kafgres_cdc_mappings
                     DROP CONSTRAINT IF EXISTS kafgres_cdc_mappings_snapshot_check,
                     ADD CONSTRAINT kafgres_cdc_mappings_snapshot_check
                         CHECK (snapshot IN ('none', 'pending', 'running', 'done', 'failed'));
             END IF;
         END $$",
        "allow a failed cdc snapshot",
    );

    // Defence in depth: even if an operator grants direct DML on kafgres_cdc_mappings, a
    // non-superuser cannot claim another role's ownership, nor change or delete another
    // role's mapping or one with no owner. `quote_ident`, since the cast to regrole reads its
    // text as an identifier and folds an unquoted "Foo" to another role, foo.
    run_ddl(
        "CREATE OR REPLACE FUNCTION kafgres_cdc_mappings_enforce_owner()
         RETURNS trigger LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
         BEGIN
             IF NOT (SELECT rolsuper FROM pg_catalog.pg_roles WHERE rolname = current_user) THEN
                 IF TG_OP = 'INSERT' THEN
                     IF NEW.owner IS DISTINCT FROM quote_ident(current_user)::regrole THEN
                         RAISE EXCEPTION 'permission denied: cannot create CDC mapping owned by %', NEW.owner
                             USING ERRCODE = 'insufficient_privilege';
                     END IF;
                 ELSIF TG_OP = 'UPDATE' THEN
                     IF OLD.owner IS DISTINCT FROM quote_ident(current_user)::regrole OR NEW.owner IS DISTINCT FROM quote_ident(current_user)::regrole THEN
                         RAISE EXCEPTION 'permission denied: cannot modify CDC mapping owned by %', OLD.owner
                             USING ERRCODE = 'insufficient_privilege';
                     END IF;
                 ELSIF TG_OP = 'DELETE' THEN
                     IF OLD.owner IS DISTINCT FROM quote_ident(current_user)::regrole THEN
                         RAISE EXCEPTION 'permission denied: cannot delete CDC mapping owned by %', OLD.owner
                             USING ERRCODE = 'insufficient_privilege';
                     END IF;
                 END IF;
             END IF;
             IF TG_OP = 'DELETE' THEN
                 RETURN OLD;
             END IF;
             RETURN NEW;
         END;
         $$",
        "create cdc mapping owner enforcement function",
    );

    run_ddl(
        "DROP TRIGGER IF EXISTS kafgres_cdc_mappings_owner_guard ON kafgres_cdc_mappings",
        "drop old cdc mapping owner guard trigger",
    );
    run_ddl(
        "CREATE TRIGGER kafgres_cdc_mappings_owner_guard
             BEFORE INSERT OR UPDATE OR DELETE ON kafgres_cdc_mappings
             FOR EACH ROW EXECUTE FUNCTION kafgres_cdc_mappings_enforce_owner()",
        "create cdc mapping owner guard trigger",
    );

    // Pin search_path on already-installed CDC management functions (which run as the
    // bootstrap superuser) so upgraded installations are protected even before ALTER EXTENSION UPDATE.
    run_ddl(
        "DO $$
         DECLARE
             ext_schema text;
         BEGIN
             SELECT n.nspname INTO ext_schema
               FROM pg_catalog.pg_extension e
               JOIN pg_catalog.pg_namespace n ON n.oid = e.extnamespace
              WHERE e.extname = 'kafgres';
             IF ext_schema IS NOT NULL THEN
                 EXECUTE format('ALTER FUNCTION %I.kafgres_add_mapping(text, text, text, text, text, text) SET search_path = pg_catalog, %I, pg_temp', ext_schema, ext_schema);
                 EXECUTE format('ALTER FUNCTION %I.kafgres_remove_mapping(text) SET search_path = pg_catalog, %I, pg_temp', ext_schema, ext_schema);
                 EXECUTE format('ALTER FUNCTION %I.kafgres_snapshot_mapping(text) SET search_path = pg_catalog, %I, pg_temp', ext_schema, ext_schema);
                 EXECUTE format('ALTER FUNCTION %I.kafgres_preview_mapping(text, text) SET search_path = pg_catalog, %I, pg_temp', ext_schema, ext_schema);
                 EXECUTE format('ALTER FUNCTION %I.kafgres_cdc_create_slot() SET search_path = pg_catalog, %I, pg_temp', ext_schema, ext_schema);
             END IF;
         END $$",
        "pin search_path on cdc management functions",
    );
}
