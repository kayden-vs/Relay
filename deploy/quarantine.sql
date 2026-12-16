-- A dump cannot prove that an old credential is still authorized.
WITH changed AS (UPDATE publisher_keys SET revoked=true WHERE NOT revoked RETURNING project,id)
INSERT INTO operator_audit(project,actor,action,target,reason)
 SELECT project,current_user,'revoke',id,'restore quarantine' FROM changed;
WITH changed AS (UPDATE signing_keys SET revoked=true WHERE NOT revoked RETURNING project,id)
INSERT INTO operator_audit(project,actor,action,target,reason)
 SELECT project,current_user,'revoke-signing',id,'restore quarantine' FROM changed;
WITH changed AS (UPDATE endpoints SET enabled=false,signing_key=NULL RETURNING project,id)
INSERT INTO operator_audit(project,actor,action,target,reason)
 SELECT project,current_user,'disable',id,'restore quarantine' FROM changed;
