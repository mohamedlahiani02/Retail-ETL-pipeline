pipeline {
    agent {
        kubernetes {
            yaml '''
                apiVersion: v1
                kind: Pod
                spec:
                  containers:
                  - name: deployer
                    image: cognirainternships.azurecr.io/deployer:c3af67b
                    command: [sleep]
                    args: [infinity]
                    securityContext:
                      runAsUser: 0
                  - name: python
                    image: python:3.11-slim
                    command: [sleep]
                    args: [infinity]
                  - name: sbt
                    image: sbtscala/scala-sbt:graalvm-ce-22.3.3-b1-java17_1.9.7_2.12.18
                    command: [sleep]
                    args: [infinity]
            '''
        }
    }

    parameters {
        choice(
            name: 'ENV',
            choices: ['dev', 'qa'],
            description: 'Target environment. Auto-detected from branch for webhook builds.'
        )
        string(
            name: 'SCALA_COMMIT',
            defaultValue: '',
            description: 'Pin a specific Scala artifact SHA. Skips build + upload entirely — artifact must already exist in the Volume.'
        )
        string(
            name: 'PYTHON_COMMIT',
            defaultValue: '',
            description: 'Pin a specific Python artifact SHA. Skips build + upload entirely — artifact must already exist in the Volume.'
        )
    }

    environment {
        DEPLOYER_IMAGE = "cognirainternships.azurecr.io/deployer:c3af67b"
        JOB_NAME       = "intern_pipeline_test"
    }

    stages {

        stage('Prepare') {
            steps {
                sh 'mkdir -p artifacts'
                script {
                    def isPR         = env.CHANGE_ID != null
                    def targetBranch = env.CHANGE_TARGET ?: ''

                    def isRelatedToRelease = (targetBranch == 'release' || env.BRANCH_NAME == 'release')
                    env.DEPLOY_ENV    = isRelatedToRelease ? 'qa' : params.ENV

                    env.IS_DRY_RUN    = (isPR && targetBranch == 'main').toString()
                    env.IS_QA_PR      = (isPR && targetBranch == 'release').toString()
                    env.IS_MERGE_MAIN = (!isPR && env.BRANCH_NAME == 'main').toString()

                    // IS_PINNED: manual run with explicit SHAs — skips build + upload,
                    // deploys using whatever artifact already sits in the Volume.
                    env.IS_PINNED = (params.SCALA_COMMIT?.trim() || params.PYTHON_COMMIT?.trim()).toString()

                    // IS_BRANCH_PUSH: any push that is not a PR, not main, and not a pinned manual run.
                    // Only lint + unit tests run in this mode.
                    env.IS_BRANCH_PUSH = (
                        env.IS_DRY_RUN    != 'true' &&
                        env.IS_QA_PR      != 'true' &&
                        env.IS_MERGE_MAIN != 'true' &&
                        env.IS_PINNED     != 'true'
                    ).toString()

                    env.SCALA_HASH = params.SCALA_COMMIT?.trim()
                        ? params.SCALA_COMMIT.trim().take(8)
                        : sh(script: "git log -1 --format='%h' -- scala_transformations/", returnStdout: true).trim()

                    env.PYTHON_HASH = params.PYTHON_COMMIT?.trim()
                        ? params.PYTHON_COMMIT.trim().take(8)
                        : sh(script: "git log -1 --format='%h' -- python_transformations/", returnStdout: true).trim()

                    def mode = env.IS_DRY_RUN     == 'true' ? 'DRY RUN (PR → main)'
                             : env.IS_QA_PR      == 'true' ? 'QA CONFIG VALIDATION (PR → release)'
                             : env.IS_MERGE_MAIN == 'true' ? 'PERMANENT DEPLOY (merge to main)'
                             : env.IS_PINNED     == 'true' ? 'PINNED DEPLOY (manual, no build)'
                             : env.IS_BRANCH_PUSH == 'true' ? 'BRANCH PUSH (lint + unit tests only)'
                             :                                'UNKNOWN'
                    echo "Mode:        ${mode}"
                    echo "Environment: ${env.DEPLOY_ENV}"
                    echo "Scala hash:  ${env.SCALA_HASH}  ${params.SCALA_COMMIT ? '(pinned)' : '(auto)'}"
                    echo "Python hash: ${env.PYTHON_HASH}  ${params.PYTHON_COMMIT ? '(pinned)' : '(auto)'}"
                }
            }
        }

        // ── VALIDATE CONFIG ──────────────────────────────────────────────────────
        // Skipped on merge to main and pinned deploys (already validated on the branch).
        stage('Validate Configuration') {
            when { expression { env.IS_MERGE_MAIN != 'true' && env.IS_PINNED != 'true' } }
            steps {
                withCredentials([
                    usernamePassword(credentialsId: 'DATABRICKS_HOST_INTERNSHIP', usernameVariable: '_HOST_U', passwordVariable: 'DATABRICKS_HOST'),
                    usernamePassword(credentialsId: 'DATABRICKS_CLIENT_ID_INTERNSHIP', usernameVariable: '_CID_U', passwordVariable: 'DATABRICKS_CLIENT_ID'),
                    usernamePassword(credentialsId: 'DATABRICKS_CLIENT_SECRET_INTERNSHIP', usernameVariable: '_CSEC_U', passwordVariable: 'DATABRICKS_CLIENT_SECRET'),
                    usernamePassword(credentialsId: 'AZURE_TENANT_ID_INTERNSHIP', usernameVariable: '_TID_U', passwordVariable: 'AZURE_TENANT_ID'),
                ]) {
                    container('deployer') {
                        sh """
                            cp -r deployer_configs/* /app/configs/
                            PYTHONPATH=/app /app/.venv/bin/python -m deployer.main auth \
                                --env ${env.DEPLOY_ENV} --job ${JOB_NAME} \
                                --var scala_hash=dryrun --var python_hash=dryrun
                        """
                    }
                }
            }
        }

        // ── LINT + UNIT TESTS ────────────────────────────────────────────────────
        // Branch push only — fast feedback before anything is built.
        stage('Lint') {
            when { expression { env.IS_BRANCH_PUSH == 'true' } }
            steps {
                container('python') {
                    sh '''
                        pip install --quiet ruff
                        ruff check python_transformations/
                    '''
                }
            }
        }

        stage('Unit Tests') {
            when { expression { env.IS_BRANCH_PUSH == 'true' } }
            steps {
                container('python') {
                    sh '''
                        pip install --quiet pytest
                        set +e
                        pytest python_transformations/ -v --tb=short \
                            --ignore=python_transformations/tests/test_gold_calculator.py
                        EC=$?
                        set -e
                        [ $EC -eq 0 ] || [ $EC -eq 5 ]
                    '''
                }
            }
        }

        // ── BUILD ────────────────────────────────────────────────────────────────
        // Skipped on: merge to main, PR to release, pinned deploys, and branch push.
        stage('Build Wheel') {
            when { expression { env.IS_MERGE_MAIN != 'true' && env.IS_QA_PR != 'true' && env.IS_PINNED != 'true' && env.IS_BRANCH_PUSH != 'true' } }
            steps {
                container('python') {
                    sh """
                        cd python_transformations
                        pip install --quiet build
                        python -m build --wheel --outdir ../artifacts
                        cd ../artifacts
                        for whl in promo_metrics-*-py3-none-any.whl; do
                            BASE=\$(echo "\$whl" | sed -E 's/(promo_metrics-[0-9.]+)(-py3-none-any\\.whl)/\\1+${env.PYTHON_HASH}\\2/')
                            mv "\$whl" "\$BASE"
                        done
                    """
                }
            }
        }

        stage('Build JAR') {
            when { expression { env.IS_MERGE_MAIN != 'true' && env.IS_QA_PR != 'true' && env.IS_PINNED != 'true' && env.IS_BRANCH_PUSH != 'true' } }
            steps {
                container('sbt') {
                    sh """
                        cd scala_transformations
                        sbt assembly
                        ORIGINAL=\$(basename target/scala-2.12/jar-validation-check-assembly-*.jar .jar)
                        cp target/scala-2.12/\${ORIGINAL}.jar ../artifacts/\${ORIGINAL}+${env.SCALA_HASH}.jar
                    """
                }
            }
        }

        // ── UPLOAD ───────────────────────────────────────────────────────────────
        // Skipped on: merge to main, PR to release, and pinned manual deploys.
        stage('Upload Artifacts') {
            when { expression { env.IS_MERGE_MAIN != 'true' && env.IS_QA_PR != 'true' && env.IS_PINNED != 'true' && env.IS_BRANCH_PUSH != 'true' } }
            steps {
                withCredentials([
                    usernamePassword(credentialsId: 'DATABRICKS_HOST_INTERNSHIP', usernameVariable: '_HOST_U', passwordVariable: 'DATABRICKS_HOST'),
                    usernamePassword(credentialsId: 'DATABRICKS_CLIENT_ID_INTERNSHIP', usernameVariable: '_CID_U', passwordVariable: 'DATABRICKS_CLIENT_ID'),
                    usernamePassword(credentialsId: 'DATABRICKS_CLIENT_SECRET_INTERNSHIP', usernameVariable: '_CSEC_U', passwordVariable: 'DATABRICKS_CLIENT_SECRET'),
                    usernamePassword(credentialsId: 'AZURE_TENANT_ID_INTERNSHIP', usernameVariable: '_TID_U', passwordVariable: 'AZURE_TENANT_ID'),
                ]) {
                    container('deployer') {
                        sh """
                            cp -r deployer_configs/* /app/configs/
                            PYTHONPATH=/app /app/.venv/bin/python -m deployer.main upload \
                                --env ${env.DEPLOY_ENV} --job ${JOB_NAME} \
                                --artifacts-dir artifacts \
                                --var scala_hash=${env.SCALA_HASH} --var python_hash=${env.PYTHON_HASH}
                        """
                    }
                }
            }
        }

        // ── VALIDATE ARTIFACTS EXIST ─────────────────────────────────────────────
        // Only on merge to main: confirms the artifacts built on the branch are
        // actually in the Volume before attempting to deploy.
        // Fails fast with a clear message if the branch build was never run.
        stage('Validate Artifacts') {
            when { expression { env.IS_MERGE_MAIN == 'true' } }
            steps {
                withCredentials([
                    usernamePassword(credentialsId: 'DATABRICKS_HOST_INTERNSHIP', usernameVariable: '_HOST_U', passwordVariable: 'DATABRICKS_HOST'),
                    usernamePassword(credentialsId: 'DATABRICKS_CLIENT_ID_INTERNSHIP', usernameVariable: '_CID_U', passwordVariable: 'DATABRICKS_CLIENT_ID'),
                    usernamePassword(credentialsId: 'DATABRICKS_CLIENT_SECRET_INTERNSHIP', usernameVariable: '_CSEC_U', passwordVariable: 'DATABRICKS_CLIENT_SECRET'),
                    usernamePassword(credentialsId: 'AZURE_TENANT_ID_INTERNSHIP', usernameVariable: '_TID_U', passwordVariable: 'AZURE_TENANT_ID'),
                ]) {
                    container('deployer') {
                        sh """
                            PYTHONPATH=/app /app/.venv/bin/python - <<'PYEOF'
import sys
sys.path.insert(0, '/app')
from deployer.auth_module import authenticate

scala_hash  = '${env.SCALA_HASH}'
python_hash = '${env.PYTHON_HASH}'

client = authenticate()

def list_paths(volume_dir):
    try:
        r = client.get(
            f"/api/2.0/fs/directories/Volumes/de_internship_data_source/default/{volume_dir}"
        )
        return [entry.get('path', '') for entry in r.json().get('contents', [])]
    except Exception:
        return []

jars   = list_paths('jars')
wheels = list_paths('wheels')

errors = []
if not any(scala_hash in p for p in jars):
    errors.append(f"No JAR with scala_hash={scala_hash} found in Volume/jars — run a branch build first.")
if not any(python_hash in p for p in wheels):
    errors.append(f"No wheel with python_hash={python_hash} found in Volume/wheels — run a branch build first.")

if errors:
    for e in errors:
        print(f"ERROR: {e}")
    sys.exit(1)

print(f"OK  JAR   (scala_hash={scala_hash})")
print(f"OK  Wheel (python_hash={python_hash})")
PYEOF
                        """
                    }
                }
            }
        }

        // ── DEPLOY ───────────────────────────────────────────────────────────────
        // Skipped only on PR to release (validate only).
        stage('Deploy Jobs') {
            when { expression { env.IS_QA_PR != 'true' && env.IS_BRANCH_PUSH != 'true' } }
            steps {
                withCredentials([
                    usernamePassword(credentialsId: 'DATABRICKS_HOST_INTERNSHIP', usernameVariable: '_HOST_U', passwordVariable: 'DATABRICKS_HOST'),
                    usernamePassword(credentialsId: 'DATABRICKS_CLIENT_ID_INTERNSHIP', usernameVariable: '_CID_U', passwordVariable: 'DATABRICKS_CLIENT_ID'),
                    usernamePassword(credentialsId: 'DATABRICKS_CLIENT_SECRET_INTERNSHIP', usernameVariable: '_CSEC_U', passwordVariable: 'DATABRICKS_CLIENT_SECRET'),
                    usernamePassword(credentialsId: 'AZURE_TENANT_ID_INTERNSHIP', usernameVariable: '_TID_U', passwordVariable: 'AZURE_TENANT_ID'),
                ]) {
                    container('deployer') {
                        sh """
                            cp -r deployer_configs/* /app/configs/
                            PYTHONPATH=/app /app/.venv/bin/python -m deployer.main deploy-jobs \
                                --env ${env.DEPLOY_ENV} --job ${JOB_NAME} \
                                --var scala_hash=${env.SCALA_HASH} --var python_hash=${env.PYTHON_HASH}
                        """
                    }
                }
            }
        }

        // ── TRIGGER & MONITOR ────────────────────────────────────────────────────
        // Dry run only: job is temporary, runs once to validate, then deleted in post.
        stage('Trigger & Monitor') {
            when { expression { env.IS_DRY_RUN == 'true' } }
            steps {
                withCredentials([
                    usernamePassword(credentialsId: 'DATABRICKS_HOST_INTERNSHIP', usernameVariable: '_HOST_U', passwordVariable: 'DATABRICKS_HOST'),
                    usernamePassword(credentialsId: 'DATABRICKS_CLIENT_ID_INTERNSHIP', usernameVariable: '_CID_U', passwordVariable: 'DATABRICKS_CLIENT_ID'),
                    usernamePassword(credentialsId: 'DATABRICKS_CLIENT_SECRET_INTERNSHIP', usernameVariable: '_CSEC_U', passwordVariable: 'DATABRICKS_CLIENT_SECRET'),
                    usernamePassword(credentialsId: 'AZURE_TENANT_ID_INTERNSHIP', usernameVariable: '_TID_U', passwordVariable: 'AZURE_TENANT_ID'),
                ]) {
                    container('deployer') {
                        sh """
                            cp -r deployer_configs/* /app/configs/
                            PYTHONPATH=/app /app/.venv/bin/python -m deployer.main trigger \
                                --env ${env.DEPLOY_ENV} --job ${JOB_NAME} \
                                --var scala_hash=${env.SCALA_HASH} --var python_hash=${env.PYTHON_HASH}
                        """
                    }
                }
            }
        }

    }

    // ── CLEANUP ──────────────────────────────────────────────────────────────────
    // Delete the temporary job only after a successful dry run.
    post {
        success {
            script {
                if (env.IS_DRY_RUN == 'true') {
                    withCredentials([
                        usernamePassword(credentialsId: 'DATABRICKS_HOST_INTERNSHIP', usernameVariable: '_HOST_U', passwordVariable: 'DATABRICKS_HOST'),
                        usernamePassword(credentialsId: 'DATABRICKS_CLIENT_ID_INTERNSHIP', usernameVariable: '_CID_U', passwordVariable: 'DATABRICKS_CLIENT_ID'),
                        usernamePassword(credentialsId: 'DATABRICKS_CLIENT_SECRET_INTERNSHIP', usernameVariable: '_CSEC_U', passwordVariable: 'DATABRICKS_CLIENT_SECRET'),
                        usernamePassword(credentialsId: 'AZURE_TENANT_ID_INTERNSHIP', usernameVariable: '_TID_U', passwordVariable: 'AZURE_TENANT_ID'),
                    ]) {
                        container('deployer') {
                            sh """
                                cp -r deployer_configs/* /app/configs/
                                PYTHONPATH=/app /app/.venv/bin/python -m deployer.main delete \
                                    --env ${env.DEPLOY_ENV} --job ${JOB_NAME} \
                                    --var scala_hash=${env.SCALA_HASH} --var python_hash=${env.PYTHON_HASH}
                            """
                        }
                    }
                }
            }
        }
        failure {
            echo "Pipeline failed — job left in Databricks for diagnosis. Delete manually when done."
        }
    }
}
