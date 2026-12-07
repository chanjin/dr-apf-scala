package drapf.agentless

/** Stable failure categories and concise next actions for run and batch reports. */
object FailureDiagnostics:
  final case class Category(code: String, label: String, nextAction: String)

  def classify(status: String, step: String, detail: String): Category =
    val text = Option(detail).getOrElse("").toLowerCase
    if status == "accepted" then Category("accepted", "수리 성공", "")
    else if text.contains("서버가 재시작되어 중단") || text.contains("server restarted") then
      Category("interrupted", "서버 재시작 중단", "실패한 실행을 열어 재개하세요. localization 결과가 저장되기 전 중단됐다면 해당 단계부터 다시 계산합니다.")
    else if text.contains("no space left") || text.contains("enospc") || text.contains("disk full") || text.contains("저장공간") then
      Category("storage", "저장공간 부족", "Docker와 작업 디스크 여유를 확인하고 불필요한 이미지·캐시를 정리한 뒤 재개하세요.")
    else if text.contains("timeout") || text.contains("timed out") || text.contains("시간 초과") then
      Category("timeout", "시간 초과", "실패 단계의 제한 시간과 로그를 확인하세요.")
    else if text.contains("syntaxerror") || text.contains("ast parse") || text.contains("trailing whitespace") || text.contains("diff --check") || step == "patch.static_verify" then
      Category("static_check", "정적 검사 실패", "실패한 검사와 변경 파일을 확인하고 수정된 패치로 재개하세요.")
    else if text.contains("cannot connect to the docker") || text.contains("docker daemon") || text.contains("swe-bench cli is missing") || text.contains("task repository is not configured") then
      Category("test_environment", "Docker/SWE-bench 환경 오류", "Docker 실행 상태, SWE-bench CLI와 task repository 경로를 확인한 뒤 테스트 단계만 재개하세요.")
    else if step == "localization.embedding" then
      Category("embedding", "임베딩 검색 실패", "Ollama 임베딩 모델과 /api/embed 응답을 확인하세요. task-knowledge 로그에서 요청이 끝났는지 확인한 뒤 재개하세요.")
    else if step.startsWith("localization") || step == "work_order.create" then
      Category("localization", "위치 찾기 실패", "저장소 조사·파일 후보·심볼 후보와 해당 LLM 요청/응답을 검토하세요.")
    else if step.startsWith("patch.propose") || text.contains("ollama") || text.contains("llm") then
      Category("llm", "LLM 호출/응답 실패", "저장된 프롬프트와 요청 패킷을 확인하고 응답 스키마에 맞춰 수동 재개하세요.")
    else if step == "patch.apply" || text.contains("patch") || text.contains("hunk") || text.contains("corrupt") then
      Category("patch", "패치 생성·적용 실패", "WorkOrder 허용 경로, diff 문맥·형식, 정적 검사 상세를 확인하세요.")
    else if step == "swebench.evaluate" && status == "rejected" then
      Category("regression_not_fixed", "회귀 테스트 미통과", "SWE-bench stdout/stderr와 테스트 결과를 검토해 패치 가설을 다시 평가하세요.")
    else if step == "repository.prepare" || step == "repository.inspect" || step == "developer.workspace" then
      Category("repository", "저장소 준비 실패", "Git mirror, 기준 커밋, worktree 상태와 실행 로그를 확인하세요.")
    else if status == "blocked" then
      Category("blocked", "차단·미판정", "차단 사유를 해결한 뒤 저장된 체크포인트에서 재개하세요.")
    else Category("workflow", "워크플로우 오류", "실패 단계와 원본 오류, task-knowledge 로그를 확인하세요.")
