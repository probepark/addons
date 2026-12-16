수정 사항 Changelog

v 0.0.28
- 짧은 플러그 상태 패킷 경고(`상태 바이트 없음`)를 플러그·패킷 길이별로 한 번만 찍음. 이전엔 패킷마다 WARNING 을 찍어서 HAOS 저널이 15분마다 25MB 씩 넘어가고 USB 부팅 디스크 쓰기가 늘었음

v 0.0.27
- HA 재시작(`homeassistant/status` = online) 후 장치 재등록·상태 재발행. 이전엔 discovery/state를 retain 없이 한 번만 보내서 HA Core 재시작마다 월패드 엔티티가 unavailable로 남고 애드온을 재시작해야 복구됐음

v 0.0.26
- 난방 비트 순서 수정: 1번 방 = BIT0 (실기에서 5번 방 난방을 켜고 BIT4 변화로 확인). 0.0.25는 순서가 뒤집혀 명령 성공을 실패로 판정하고 30회 재전송했음

v 0.0.25
- 온도조절기 그룹 상태 패킷(F7 36 1F 81) 파싱 수정: PACKETS.md 형식([에러][난방 비트][외출 비트][예약][온수] + 방별 설정/현재 온도)대로 읽어 `thermostat_01_01`~`01_05`로 발행. 기존 코드는 방당 4바이트로 읽어 `invalid literal for int()` 오류가 나고 `thermostat_15_xx`/`02~05_xx` 엔티티에 잘못된 값을 냈음
- 온도 설정/난방 명령을 방 주소(그룹 바이트 1{방}) + 데이터 길이 1 형식으로 수정, 0.5도(BIT7) 지원

v 0.0.24
- 거실 1/2 조명 ON 패킷에서 잘못 사용하던 `F1` 상태 바이트를 표준 `01`로 복구
- 구 EzVille RS485 Addon과 동시 실행 시 소켓/엔티티 충돌하므로 Simple 애드온만 사용

v 0.0.23
- MQTT mode + EW11 TCP fallback 환경에서 조명/월패드 명령도 MQTT ew11/send가 아니라 실제 연결된 TCP socket으로 전송

v 0.0.22
- EW11 TCP fallback에서 짧은 plug 상태 패킷이 들어와도 수신 루프가 오류 폭주하지 않도록 방어

v 0.0.21
- EW11 TCP fallback 활성화 시 헬스체크도 socket 수신 타이머를 보도록 수정

v 0.0.20
- MQTT mode에서도 EW11 TCP 수신 fallback을 기본 활성화해 ew11/recv MQTT가 멈춰도 상태 패킷을 직접 수신

v 0.0.19
- EW11/RS485 수신 헬스체크를 일반 MQTT 트래픽과 분리
- HA status/discovery 메시지만 들어오는 상태에서 수신 루프가 죽어도 자동 복구/재시작되도록 수정
- 헬스체크 회귀 테스트 추가

v 0.0.1
준비중
