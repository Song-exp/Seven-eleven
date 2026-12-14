# 7-Eleven NPD AI — 이기종 그래프 기반 신상품 성공 예측
> 편의점 신상품을 **상품·키워드·IP(콜라보)·트렌드**가 얽힌 이기종 그래프(HIN)로 만들고, GNN으로 출시 전 성공 가능성과 "잘 팔리는 조합"을 추천하는 프레임워크

| 기간 | 형태 | 팀 | 내 역할 | 수상 |
|---|---|---|---|---|
| 2026.04–07 | 세븐일레븐 신상품 흥행 예측 산학협력 | 6명 | 팀장 · 키워드 수집·전처리 파이프라인, HGT 모델링 | 🏅 대표이사 표창장, 디지털혁신부문장 수료증 · 우수 프로젝트 선정 |

## 문제
편의점 신상품(NPD)은 매주 쏟아지지만 대부분 몇 주 안에 사라진다. 기획 단계에서 볼 수 있는 정보는
상품명·속성·콜라보 IP·소셜 트렌드 정도인데, 이것들이 **서로 어떻게 엮일 때** 성공하는지는 표 형태 모델로 잡기 어렵다.

## 결과
- 편의점 3사 신상품 5,161개(세븐일레븐 2,996 · CU 1,162 · GS25 1,003)로 **노드 8,788개 · 엣지 46,600개** HIN 구축
- 최종 모델(`v2_sweepA`) **Test PR-AUC 0.608** — 랜덤 기준(양성 비율 0.236) 대비 약 2.6배, 베이스라인(0.527) 대비 +15%
- **데이터 누수 진단**: PR-AUC 0.696까지 올랐던 모델에서 출시 후에만 알 수 있는 동시구매 엣지(`co_offline`·`co_quick`)가 누수임을 증명하고 제거 → 수치는 낮아져도 실제 기획 시점에 쓸 수 있는 모델로 정정
- 시드 키워드 → 조합 키워드 추천(예: `마라` → 유산슬·중독성·샹궈…)과 MD 처방 API, 대시보드 데모

```mermaid
graph LR
    A["exp01 베이스라인<br/>PR-AUC 0.527"] --> B["exp21 관계 14종<br/>0.687"]
    B --> C["exp41 IP-IP 복원<br/>0.696 (누수 포함)"]
    C --> D["exp47 누수 제거<br/>0.570"]
    D --> E["v2_sweepA 장바구니 보완 엣지<br/>0.608 ✅"]
```

## 접근 방법
```
[원천]  POS 매출 · 온라인 주문 · 상품 마스터 · 프로모션 · 인스타그램/블로그 · 트렌드 미디어
   ▼  preprocessing/pipeline (pipeline0~5)
[LLM 속성 추출]  상품명 → 맛·식감·형태·TPO 등 7대 속성 키워드 (Ollama / Claude)
   ▼  src/data_builder
[HIN]  Product · Keyword · IP · Trend 노드 + 관계 18종
   ▼  src/models · src/train
[GNN]  HGT / KGAT + DiffMG(메타그래프 탐색) · bi-level 최적화 · 관계별 중요도 α로 설명
   ▼  src/eval
[서빙]  성공 확률 · 조합 추천 · 잠식(cannibalization) 분석 API → 대시보드
```
성공 라벨 기준, 관계 설계 근거, 실험 47회의 의사결정 기록은 [docs/](docs/)에 있다. 시작점:
[최종 진화 보고서](docs/final_evolution_report.md) · [아키텍처](docs/ARCHITECTURE.md) · [폴더 규칙](docs/DIRECTORY_MAP.md) · [실험 로그](docs/experiments_master_log.md)

## 기술 스택
Python · PyTorch · PyTorch Geometric (HGT, KGAT) · pandas · FastAPI · Ollama / Claude API · Docker · Railway

## 폴더 구조
```
├── src/
│   ├── data_builder/    노드·엣지 생성, LLM 속성 추출 오케스트레이션
│   ├── models/          HGT · KGAT · DiffMG
│   ├── train/           학습 루프 (bi-level)
│   └── eval/            평가 · 추천 · 서빙 API
├── preprocessing/       단계별 전처리 파이프라인 + 설계 노트북
├── experiments/         실험 설정(exp01~47, v2)과 결과 지표
├── eda/                 탐색 분석 노트북 · 리포트
├── configs/             모델·학습 설정 (하이퍼파라미터는 여기서만)
├── scripts/             분석·점검 유틸리티
├── Dashboard/           대시보드 백엔드 (키워드 추출 API)
├── docs/                방법론 · 실험 기록 · 운영 가이드
└── tests/
```

## 실행 방법
```bash
pip install -r requirements.txt
python -m src.train.trainer                                         # 학습 (설정: configs/train_config.yaml)
python -m src.eval.export_results                                  # 지표·관계 중요도 리포트
uvicorn src.eval.api:app --port 8000                                # 서빙 API
```
원천 데이터와 학습 산출물(`data/`, `serving_assets/`)은 포함되어 있지 않아 그대로는 재현되지 않는다. 스키마는 [docs/data_schema.md](docs/data_schema.md) 참고.

## 데이터 & 라이선스
- 기업 제공 데이터(POS 매출·온라인 주문·상품 마스터·프로모션)와 이를 가공한 파일·모델 가중치는 **이 리포에 포함하지 않는다.** 원천 데이터와 모델 가중치는 커밋 이력에도 없고, 노트북은 출력을 비운 상태다.
- 소셜 데이터(인스타그램·블로그·트렌드 미디어)는 분석 목적으로 수집했으며 원문은 공개하지 않는다.
- 키워드 정제용 사전(`src/eval/keyword_extract/data/`의 불용어·허용어 목록)만 포함한다.
