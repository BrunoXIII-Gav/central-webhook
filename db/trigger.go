package db

import (
	"context"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
)

type TriggerOptions struct {
	UpdateEntityURL     *string
	NewSubmissionURL    *string
	ReviewSubmissionURL *string
}

// Example parsed JSON
// {"action":"entity.update.version","actorId":1,"details":{"entityDefId":1001,...},"dml_action":"INSERT"}}

func CreateTrigger(ctx context.Context, dbPool *pgxpool.Pool, tableName string, opts TriggerOptions) error {
	// This trigger runs on the `audits` table by default, and creates a new event
	// in the odk-events queue when a new event is created in the table

	if tableName == "" {
		// default table (this is configurable for easier tests mainly)
		tableName = "audits"
	}

	// Create SQL trigger function dynamically, based on params
	caseStatements := ""

	if opts.UpdateEntityURL != nil {
		caseStatements += fmt.Sprintf(`
			WHEN 'entity.update.version' THEN
				SELECT entity_defs.data
				INTO result_data
				FROM entity_defs
				WHERE entity_defs.id = (NEW.details->>'entityDefId')::int;

				js := jsonb_set(js, '{data}', result_data, true);

				PERFORM http_set_curlopt('CURLOPT_CONNECTTIMEOUT', '2');
				PERFORM http_set_curlopt('CURLOPT_TIMEOUT',        '40');

				-- 3) statement_timeout local (corta a los 45s si cuelga)
				PERFORM set_config('statement_timeout', '45s', true);

				-- POST simple
				PERFORM http_post('%s', js::text, 'application/json');

				-- marcar enviado
				js := jsonb_set(js, '{http_sent}', 'true'::jsonb, true);
				js := jsonb_set(js, '{data}', '"Sent via HTTP"'::jsonb, true);

				-- notificación ligera
				PERFORM pg_notify('odk-events', js::text);
		`, *opts.UpdateEntityURL)
	}

	// You need insstall the http extension for this to work
	// For ubuntu "sudo apt install postgresql-17-http" / Replace 17 with your version of PostgreSQL
	// Documentation: https://github.com/pramsey/pgsql-http
	// Then, you need to run "CREATE EXTENSION IF NOT EXISTS http";
	if opts.NewSubmissionURL != nil {
		caseStatements += fmt.Sprintf(`
			WHEN 'submission.create' THEN
			-- 1) Payload que enviarás por HTTP
			SELECT jsonb_build_object('xml', submission_defs.xml)
			INTO result_data
			FROM submission_defs
			WHERE submission_defs.id = (NEW.details->>'submissionDefId')::int;

			js := jsonb_set(js, '{data}', result_data, true);

			-- 2) Timeouts de cURL
			PERFORM http_set_curlopt('CURLOPT_CONNECTTIMEOUT', '2');
			PERFORM http_set_curlopt('CURLOPT_TIMEOUT',        '40');

			-- 3) statement_timeout local (corta a los 45s si cuelga)
			PERFORM set_config('statement_timeout', '45s', true);

			-- 4) Llamada HTTP y CAPTURA del status
			DECLARE
				v_status integer;
			BEGIN
				SELECT (r).status
				INTO v_status
				FROM (SELECT http_post('%s', js::text, 'application/json') AS r) s;

				-- 5) Tratar 4xx/5xx como error (sin RAISE si no quieres)
				IF v_status >= 400 THEN
				js := jsonb_set(js, '{http_sent}', 'false'::jsonb, true);
				js := jsonb_set(js, '{http_error}', jsonb_build_object('code','HTTP','status',v_status), true);
				js := jsonb_set(js, '{data}', '"Skipped notify"'::jsonb, true);
				PERFORM pg_notify('odk-events', js::text);
				RETURN NEW;
				END IF;

				-- 6) ÉXITO: marca y notifica ligero
				js := jsonb_set(js, '{http_sent}', 'true'::jsonb, true);
				js := jsonb_set(js, '{data}', '"Sent via HTTP"'::jsonb, true);
				PERFORM pg_notify('odk-events', js::text);

			EXCEPTION
				WHEN query_canceled THEN
				js := jsonb_set(js, '{http_sent}', 'false'::jsonb, true);
				js := jsonb_set(js, '{http_error}', jsonb_build_object('code', SQLSTATE, 'message', SQLERRM), true);
				js := jsonb_set(js, '{data}', '"Skipped notify"'::jsonb, true);
				PERFORM pg_notify('odk-events', js::text);
				RETURN NEW;

				WHEN OTHERS THEN
				js := jsonb_set(js, '{http_sent}', 'false'::jsonb, true);
				js := jsonb_set(js, '{http_error}', jsonb_build_object('code', SQLSTATE, 'message', SQLERRM), true);
				js := jsonb_set(js, '{data}', '"Skipped notify"'::jsonb, true);
				PERFORM pg_notify('odk-events', js::text);
				RETURN NEW;
			END;
		`, *opts.NewSubmissionURL)
	}

	if opts.ReviewSubmissionURL != nil && strings.TrimSpace(*opts.ReviewSubmissionURL) != "" {
		caseStatements += fmt.Sprintf(`
			WHEN 'submission.update' THEN
				SELECT jsonb_build_object('instanceId', submission_defs."instanceId")
				INTO result_data
				FROM submission_defs
				WHERE submission_defs.id = (NEW.details->>'submissionDefId')::int;

				js := jsonb_set(js, '{data}', jsonb_build_object('reviewState', js->'details'->>'reviewState'), true);
				js := jsonb_set(js, '{details}', (js->'details')::jsonb - 'reviewState', true);
				js := jsonb_set(js, '{details}', (js->'details') || result_data, true);

				-- POST simple (sin validaciones)
				PERFORM http_post('%s', js::text, 'application/json');

				-- >>> Clave: marca que ya fue enviado por HTTP <<<
				js := jsonb_set(js, '{http_sent}', 'true'::jsonb, true);
				js := jsonb_set(js, '{data}', '"Sent via HTTP"'::jsonb, true);

				-- Notificación ligera
				PERFORM pg_notify('odk-events', js::text);
		`, *opts.ReviewSubmissionURL)
	}

	// default ELSE case (always included)
	caseStatements += `
		ELSE
			RETURN NEW;
	`

	// full function SQL
	createFunctionSQL := fmt.Sprintf(`
		CREATE OR REPLACE FUNCTION new_audit_log() RETURNS trigger AS
		$$
		DECLARE
			js jsonb;
			action_type text;
			result_data jsonb;
		BEGIN
			action_type := NEW.action;

			IF (action_type = 'submission.create' AND TG_OP != 'INSERT') OR
			(action_type IN ('entity.update.version', 'submission.update') AND TG_OP NOT IN ('INSERT', 'UPDATE')) THEN
				RETURN NEW;
			END IF;

			SELECT to_jsonb(NEW.*) INTO js;
			js := jsonb_set(js, '{dml_action}', to_jsonb(TG_OP));

			CASE action_type
			%s
			END CASE;

			RETURN NEW;
		END;
		$$ LANGUAGE 'plpgsql';
	`, caseStatements)

	// SQL for dropping the existing trigger
	dropTriggerSQL := fmt.Sprintf(`
		DROP TRIGGER IF EXISTS new_audit_log_trigger
		ON %s;
	`, tableName)

	// SQL for creating the new trigger
	createTriggerSQL := fmt.Sprintf(`
		CREATE TRIGGER new_audit_log_trigger
			AFTER INSERT ON %s
			FOR EACH ROW
				EXECUTE FUNCTION new_audit_log();
	`, tableName)

	// Acquire a connection from the pool, close after all statements executed
	conn, err := dbPool.Acquire(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	if _, err := conn.Exec(ctx, createFunctionSQL); err != nil {
		return fmt.Errorf("failed to create function: %w", err)
	}
	if _, err := conn.Exec(ctx, dropTriggerSQL); err != nil {
		return fmt.Errorf("failed to drop trigger: %w", err)
	}
	if _, err := conn.Exec(ctx, createTriggerSQL); err != nil {
		return fmt.Errorf("failed to create trigger: %w", err)
	}

	return err
}
