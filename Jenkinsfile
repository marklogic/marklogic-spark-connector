@Library('shared-libraries') _

def publishGradleHome = null

def runtests(){
  // 'set -e' causes the script to fail if any command fails.
  sh label:'deploy-test-app', script: '''#!/bin/bash
    set -e
    export JAVA_HOME=$JAVA17_HOME_DIR
    export GRADLE_USER_HOME=$WORKSPACE/$GRADLE_DIR
    export PATH=$JAVA_HOME/bin:$PATH
    cd marklogic-spark-connector
    ./gradlew -i mlWaitTillReady
    ./gradlew -i mlWaitTillReady
    ./gradlew mlTestConnections
    ./gradlew -i mlDeploy
    echo "Loading data a second time to try to avoid Optic bug with duplicate rows being returned."
    ./gradlew -i mlLoadData
  '''

  sh label:'test', script: '''#!/bin/bash
    set -e
    export JAVA_HOME=$JAVA17_HOME_DIR
    export GRADLE_USER_HOME=$WORKSPACE/$GRADLE_DIR
    export PATH=$JAVA_HOME/bin:$PATH
    cd marklogic-spark-connector
    ./gradlew clean test jacocoTestReport || true
  '''
  junit '**/build/**/*.xml'
}

def tearDownDocker() {
  updateWorkspacePermissions()
  sh label:'mlcleanup', script: '''#!/bin/bash
    cd marklogic-spark-connector
    docker-compose down -v || true
  '''
  cleanupDocker()
}

pipeline{
  agent none

  triggers{
    parameterizedCron(env.BRANCH_NAME == "develop" ? "00 02 * * * % regressions=true" : "")
  }
  parameters{
    booleanParam(name: 'regressions', defaultValue: false, description: 'indicator if build is for regressions')
  }

  options {
    checkoutToSubdirectory 'marklogic-spark-connector'
    buildDiscarder logRotator(artifactDaysToKeepStr: '7', artifactNumToKeepStr: '', daysToKeepStr: '30', numToKeepStr: '')
  }

  environment{
    JAVA17_HOME_DIR="/home/builder/java/jdk-17.0.2"
    GRADLE_DIR   =".gradle"
    DMC_USER     = credentials('MLBUILD_USER')
    DMC_PASSWORD = credentials('MLBUILD_PASSWORD')
  }

  stages{

    stage('tests'){
      agent {label 'devExpLinuxPool'}
      steps{
        cleanupDocker()
        sh label:'mlsetup', script: '''#!/bin/bash
            echo "Removing any running MarkLogic server and clean up MarkLogic data directory"
            sudo /usr/local/sbin/mladmin remove
            docker-compose down -v || true
            sudo /usr/local/sbin/mladmin cleandata
            cd marklogic-spark-connector
            MARKLOGIC_LOGS_VOLUME=/tmp docker-compose up -d --build
          '''
        runtests()
      }
      post{
        always{
          tearDownDocker()
        }
      }
    }

    stage('publish'){
      agent {label 'devExpLinuxPool'}
      when {
        branch 'develop'
      }
      steps{
        script {
          publishGradleHome = sh(
            script: 'mktemp -d "$WORKSPACE/gradle-publish-XXXXXXXXXX"',
            returnStdout: true
          ).trim()
          withEnv(["GRADLE_USER_HOME=${publishGradleHome}"]) {
            withCredentials([usernamePassword(
              credentialsId: 'ml-maven-artifactory-publish',
              usernameVariable: 'ORG_GRADLE_PROJECT_mavenUser',
              passwordVariable: 'ORG_GRADLE_PROJECT_mavenPassword'
            )]) {
              sh label:'publish', script: '''#!/bin/bash
                set -e
                set +x
                : "${ORG_GRADLE_PROJECT_publishUrl:?Global publish URL is missing}"
                : "${ORG_GRADLE_PROJECT_mavenUser:?Maven username is missing}"
                : "${ORG_GRADLE_PROJECT_mavenPassword:?Maven password is missing}"

                export JAVA_HOME=$JAVA17_HOME_DIR
                export PATH=$JAVA_HOME/bin:$PATH
                cd marklogic-spark-connector
                ./gradlew clean
                ./gradlew publish
              '''
            }
          }
        }
      }
      post {
        always {
          script {
            if (publishGradleHome) {
              withEnv(["PUBLISH_GRADLE_HOME=${publishGradleHome}"]) {
                sh '''#!/bin/bash
                  set -e
                  rm -rf -- "$PUBLISH_GRADLE_HOME"
                  test ! -e "$PUBLISH_GRADLE_HOME"
                  echo "Temporary Gradle home removed"
                '''
              }
            }
          }
        }
      }
    }

    stage('regressions'){
      agent {label 'devExpLinuxPool'}
      when{
        allOf{
          branch 'develop'
          expression {return params.regressions}
        }
      }
      steps{
            cleanupDocker()
            sh label:'mlsetup', script: '''#!/bin/bash
                echo "Removing any running MarkLogic server and clean up MarkLogic data directory"
                sudo /usr/local/sbin/mladmin remove
                sudo /usr/local/sbin/mladmin cleandata
                cd marklogic-spark-connector
                mkdir -p docker/marklogic/logs
                docker-compose down -v || true
                MARKLOGIC_LOGS_VOLUME=/tmp docker-compose up -d --build
            '''
            runtests()
      }
      post{
        always{
          tearDownDocker()
        }
      }
    }
  }
}
