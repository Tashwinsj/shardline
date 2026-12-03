pipeline {
  agent any
  options { timeout(time: 30, unit: 'MINUTES') }
  stages {
    stage('Test') {
      steps {
        sh 'go test -count=1 ./...'
      }
    }
    stage('Fault injection') {
      steps {
        sh 'go test -count=1 -run "TestFaultInjection|TestRecoverSmallVolume|TestReadSurvivesThreeChunkFailures" ./...'
      }
    }
  }
  post {
    failure {
      echo 'Durability check failed: object bytes or checksums changed after chunk-server faults.'
    }
  }
}
