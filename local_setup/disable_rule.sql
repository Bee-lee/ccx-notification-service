-- Copyright 2026 Red Hat, Inc
--
-- Licensed under the Apache License, Version 2.0 (the "License");
-- you may not use this file except in compliance with the License.
-- You may obtain a copy of the License at
--
--      http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing, software
-- distributed under the License is distributed on an "AS IS" BASIS,
-- WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
-- See the License for the specific language governing permissions and
-- limitations under the License.

-- Disables TEST_RULE_CRITICAL_IMPACT for the cluster in report.json, the same
-- way Advisor does when a customer disables a recommendation for one cluster.
-- cluster_rule_toggle uses the report component as rule_id. rule_disable (the
-- whole organization) uses it without the ".report" suffix.
INSERT INTO cluster_rule_toggle (cluster_id, rule_id, error_key, org_id, disabled, disabled_at, updated_at)
VALUES ('34c3ecc5-624a-49a5-bab8-4fdc5e51a266', 'ccx_rules_ocp.external.rules.test_rule.report', 'TEST_RULE_CRITICAL_IMPACT', '1', 1, now(), now())
ON CONFLICT (cluster_id, rule_id, error_key) DO UPDATE SET disabled = 1, disabled_at = now(), updated_at = now();
