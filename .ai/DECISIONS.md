# FlowForge — Talimat Dışı Kararlar

> Kural: Ajan, uygulama talimatında belirtilmeyen bir karar vermek veya talimattan
> sapmak ZORUNDA kalırsa, kodu yazmadan ÖNCE buraya kayıt düşer.
> Buraya yazılmamış her sapma kural ihlalidir.
> İnsan (Melih) her kaydı inceler ve Durum alanını günceller.

---
<!-- ŞABLON:

## D-001 — [TARİH] — <kısa başlık>
- **Bağlam:** Hangi görevde, hangi belirsizlik/engel çıktı?
- **Karar:** Ne yapıldı?
- **Alternatifler:** Neden diğer yollar seçilmedi? (1-2 cümle)
- **Etki:** Hangi dosyalar/şemalar etkilendi? Tasarım dokümanıyla çelişiyor mu?
- **Durum:** ⏳ İnceleme bekliyor / ✅ Onaylandı / ❌ Geri alınacak

-->
---

## D-001 — 2026-06-10 — Outbox batch fail-fast ordering
- **Bağlam:** Görev 1.5 OutboxPublisher davranışı incelenirken batch ortasında bir publish hatası olduğunda sonraki kayıtların publish edilmeye devam ettiği görüldü. Bu, aynı `aggregate_id`/run içindeki event ordering varsayımını bozabilir.
- **Karar:** Batch döngüsü ilk publish başarısızlığında fail-fast davranacak ve `break` ile duracak. Değişiklikler batch sonunda tek `SaveChangesAsync` çağrısıyla kaydedilecek; başarısız kayıt silinmeyecek, `attempt_count++` ile sonraki 500ms turunda yeniden denenecek.
- **Alternatifler:** Aggregate bazlı atlama düşünüldü; fakat aynı batch içinde aggregate gruplama/atlama karmaşıklığı Faz 1 kapsamı için değmez. Basit fail-fast davranış ordering varsayımını daha açık korur.
- **Etki:** `src/FlowForge.Outbox/OutboxPublisher.cs` davranışı değişir. Tasarım §5.4 ile uyumludur; hatta `SaveChangesAsync` çağrısını batch sonuna taşıyarak örnek kalıba daha çok yaklaşır.
- **Durum:** ⏳ İnceleme bekliyor

## D-002 — 2026-06-10 — StepCompleted carries step definitions
- **Bağlam:** Görev 1.6 Worker, sonraki step'i `StepCompleted` eventinden çalıştıracak ve worker stateless kalacak. Worker_db şeması yalnızca `job_step_runs`, `outbox_messages` ve `processed_messages` içerdiği için worker'ın sonraki step tanımına erişmesi event payload'ına bağlı.
- **Karar:** `StepCompleted` payload'ı `runId`, `stepNo`, `output` alanlarına ek olarak `steps[]` taşıyacak. Böylece `JobRunRequested` ile gelen step listesi saga zinciri boyunca korunur.
- **Alternatifler:** Worker_db'ye job definition tablosu eklemek reddedildi; tasarım §6.2 worker_db şemasını genişletirdi. ControlPlane'den job tanımı çekmek reddedildi; worker'ı ControlPlane'e runtime bağımlı yapardı.
- **Etki:** `src/FlowForge.Contracts/StepCompleted.cs`, ilgili unit test ve Worker event üretimi etkilenir. Event adı değişmez; yalnızca payload genişler.
- **Durum:** ⏳ İnceleme bekliyor

## D-003 — 2026-06-11 — Outbox topic column for DLQ publishing
- **Bağlam:** Görev 2.3 retry tükendiğinde orijinal mesajın DLQ topic'ine kayıpsız aktarılması ve `StepFailed` eventinin aynı güvenceyle yayınlanması gerekiyor. Mevcut outbox yalnızca varsayılan `flowforge.job.events` topic'ine publish ediyordu.
- **Karar:** `outbox_messages` tablosuna nullable `topic` kolonu eklendi. `null` değeri varsayılan `flowforge.job.events` anlamına gelir; DLQ kopyası `topic=flowforge.job.events.dlq` ve `aggregate_id=runId` ile, `StepFailed` ise varsayılan topic ile aynı transaction'da outbox'a yazılır. OutboxPublisher fail-fast davranışı topic'ten bağımsız korunur.
- **Alternatifler:** DLQ'ya worker içinden direkt Kafka produce etmek reddedildi; produce ve DB transaction arasında crash olursa DLQ kaydı ya da `StepFailed` kaydı kaybolabilir/ayrışabilirdi.
- **Etki:** İki DB migration'ı, shared outbox entity/publisher ve Worker retry-exhausted yolu etkilenir. Varsayılan topic davranışı `topic IS NULL` ile geriye dönük uyumludur.
- **Durum:** ⏳ İnceleme bekliyor

## D-004 — 2026-06-11 — Compensation retry is out of scope
- **Bağlam:** Görev 2.4 compensation zincirinde `CompensateStep` işlemi başarısız olabilir. Faz 2 hedefi ters sıra saga akışını kurmak; compensation retry politikası ayrıca tasarlanmadı.
- **Karar:** Compensation adımlarında retry yapılmayacak. `StepExecutor.CompensateAsync` hata verirse WARN loglanır, `job_step_runs` satırına `Compensated` status'ü ve hata metni yazılır, zincir `StepCompensated` ile devam eder.
- **Alternatifler:** Compensation için Polly retry eklemek reddedildi; retry sayısı/backoff/idempotency semantiği Faz 2 kapsamı dışı ve ana retry davranışını karmaşıklaştırırdı. Zinciri durdurmak reddedildi; başarısız iş akışının terminal `JobRunFailed` projeksiyonuna ulaşmasını engellerdi.
- **Etki:** `src/FlowForge.Worker/Steps/StepExecutor.cs` ve `src/FlowForge.Worker/Kafka/JobEventsConsumer.cs` davranışı etkilenir. Bu karar compensation güvenilirliğini değil, saga kapanışını önceliklendirir.
- **Durum:** ⏳ İnceleme bekliyor

## D-005 — 2026-06-11 — Chaos seed uses no retry on failing step
- **Bağlam:** Görev 2.5 canlı doğrulamada `monthly-sales-report-chaos` job'ının 5+ tetiklemede en az bir `Failed` run üretmesi bekleniyor. `chaos_fail_rate=0.3` ve varsayılan `maxRetries=3` birlikte kalırsa bir run'ın gerçekten tükenme olasılığı yaklaşık `0.3^4`, yani yüzde 0.8 olur.
- **Karar:** Chaos seed job'ında yalnız `GenerateReport` adımı `chaos_fail_rate=0.3`, `duration_ms=2000` ve `maxRetries=0` ile oluşturuldu. Böylece chaos exception retry mekanizmasına normal hata gibi girer, ama canlı smoke kısa sürede DLQ/compensation yolunu görebilir. Mevcut `monthly-sales-report` job'ına dokunulmadı.
- **Alternatifler:** Varsayılan `maxRetries=3` ile bırakmak reddedildi; 5+ run şartında Failed gözlemek pratik olarak güvenilmezdi. `chaos_fail_rate` değerini yükseltmek reddedildi; görev tanımı açıkça `0.3` istedi.
- **Etki:** `src/FlowForge.ControlPlane/Data/ControlPlaneSeeder.cs` seed verisi etkilenir. Runtime sözleşme değişmez; yalnız demo/test job'ının retry sayısı farklıdır.
- **Durum:** ⏳ İnceleme bekliyor

## D-006 — 2026-06-11 — Running step rows carry recovery context
- **Bağlam:** Görev 2.6 zombi temizleyici `Running + heartbeat > 60 sn eski` adımları `Failed` yapıp `StepFailed` yayınlamalı. `StepFailed` payload'ı D-002/D-004 çizgisinde `steps[]` taşımak zorunda; ayrıca orijinal Kafka mesajı yeniden teslim edilirse aynı adım yeniden çalışmamalı.
- **Karar:** `job_step_runs` tablosuna nullable `steps jsonb` ve `source_message_id uuid` kolonları eklendi. Worker adımı çalıştırmadan önce `Running` satırı yazar; bu satır step listesi ve kaynak envelope `messageId` değerini taşır. Zombi temizleyici startup'ta ve ardından 30 sn'de bir çalışır; aynı transaction'da satırı `Failed` yapar, `StepFailed` outbox'a ekler ve `source_message_id` için `processed_messages` kaydı yazar.
- **Alternatifler:** Step listesini temizleyicide boş bırakmak reddedildi; compensation zinciri gerçek step tanımlarını kaybederdi. Orijinal mesaj redelivery'sini Kafka offset'e bırakmak reddedildi; crash sonrası aynı iş hem zombi `StepFailed` hem yeniden çalışma yoluna girebilirdi.
- **Etki:** Worker DB migration'ları, `JobStepRun`, `JobEventsConsumer`, `StepHeartbeat` ve `ZombieStepCleaner` etkilenir. ControlPlane şeması değişmez.
- **Durum:** ⏳ İnceleme bekliyor

## D-007 — 2026-06-11 — Integration Kafka uses raw Testcontainers container
- **Bağlam:** Görev 2.7 integration test fixture'ında `Testcontainers.Kafka` modülünün `KafkaBuilder`/`GetBootstrapAddress()` yolu bu Windows + Docker Desktop ortamında `9092/tcp` mapping'i üretmedi; custom listener ile de broker controller erişimi kararsız kaldı.
- **Karar:** Integration test Kafka fixture'ı Testcontainers generic `ContainerBuilder` ile `apache/kafka:3.9.0` KRaft container'ı olarak kuruldu. Ayarlar `docker-compose.yml` içindeki çalışan Kafka konfigürasyonunun test karşılığıdır; dış bootstrap adresi `localhost:19093` olarak sabitlendi.
- **Alternatifler:** `Testcontainers.Kafka` paketini tutmak reddedildi; test kodu modül API'sini kullanmıyor ve boş paket bağımlılığı yanıltıcı olurdu. Kafka mantığını mocklamak reddedildi; 2.7'nin amacı gerçek consumer/publisher ve gerçek broker davranışını sınamak.
- **Etki:** `tests/FlowForge.IntegrationTests/FlowForgeFixture.cs` ve integration test paket referansları etkilenir. Test hâlâ Testcontainers ile gerçek Kafka/PostgreSQL ayağa kaldırır; tasarım §10'un gerçek altyapı beklentisiyle uyumludur.
- **Durum:** ⏳ İnceleme bekliyor

## D-008 — 2026-06-11 — Dashboard reads worker_db directly
- **Bağlam:** Görev 2.8 RunDetail sayfası step timeline'ı için `worker_db.job_step_runs` satırlarını göstermeli. Bu veri ControlPlane API projeksiyonunda yok ve Worker servisinin içinde tutuluyor.
- **Karar:** ControlPlane içine read-only `WorkerReadDbContext` eklendi ve `ConnectionStrings:WorkerDb` ile worker_db'den sadece `job_step_runs` okuması yapıldı. Dashboard verisi aynı process içinde DbContext üzerinden okunur; API endpointleri ve Swagger aynen korunur.
- **Alternatifler:** Dashboard'un mevcut HTTP API endpointleri üzerinden okuması reddedildi; aynı process içinde gereksiz network/serialization hop'u olur ve step verisi zaten API'de yok. Step verisini eventlerden ControlPlane projeksiyonuna almak reddedildi; daha doğru uzun vadeli model olsa da Faz 2 kapsamını aşar ve yeni projeksiyon/şema tasarımı gerektirir.
- **Etki:** `src/FlowForge.ControlPlane/Data/WorkerReadDbContext.cs`, dashboard query servisi, appsettings ve compose connection stringleri etkilenir. Worker şeması değişmez; ControlPlane yalnız okuma yapar.
- **Durum:** ⏳ İnceleme bekliyor

## D-009 — 2026-06-11 — Worker logs bypass outbox
- **Bağlam:** Görev 3.1'de Worker step logları yanlışlıkla outbox üzerinden `flowforge.job.logs` topic'ine yazıldı. Talimatın üçüncü maddesi logların outbox'tan geçmemesini gerektiriyordu; bu sessiz sapma DECISIONS'a koddan önce yazılmadığı için süreç ihlalidir.
- **Karar:** Worker logları `JobLogPublisher` ile mevcut singleton Kafka producer'ı paylaşarak doğrudan `flowforge.job.logs` topic'ine fire-and-forget `Produce` edilir. Key `runId`; produce await edilmez; delivery handler ve synchronous produce hataları yalnız WARN loglar.
- **Alternatifler:** Logları outbox'ta tutmak reddedildi; telemetri ile iş/saga verisi farklı garanti sınıflarıdır. Log outbox'u şişerse D-001 fail-fast davranışıyla saga eventlerinin yayını gecikebilir. İlk uygulamada outbox seçilmesinin nedeni DLQ için kurulan nullable `topic` desenini fazla genelleyip logları da aynı transaction güvencesine almak istememdi; bu, 3.1 talimatına aykırıydı.
- **Etki:** `src/FlowForge.Worker/Kafka/JobEventsConsumer.cs`, `WorkerStepLogFactory`, yeni `JobLogPublisher`, Worker DI kayıtları ve unit test etkilenir. DB şeması değişmez; saga outbox'u artık job log kayıtlarıyla büyümez.
- **Durum:** ⏳ İnceleme bekliyor

## D-010 — 2026-06-11 — Worker and LogIndexer liveness via exec probes
- **Bağlam:** Görev 4.2 Worker ve LogIndexer için liveness probe istiyor, ancak bu servislerde HTTP endpoint yok. Talimat yeni framework/HTTP endpoint eklememeyi şart koşuyor.
- **Karar:** Worker ve LogIndexer Deployment'larında `exec` liveness probe kullanılacak. Probe, container içindeki PID 1 komut satırında beklenen DLL adını (`FlowForge.Worker.dll` veya `FlowForge.LogIndexer.dll`) arar. Bu, .NET process'in hâlâ doğru entrypoint olarak çalıştığını sade biçimde doğrular.
- **Alternatifler:** Worker/LogIndexer'a HTTP health endpoint eklemek reddedildi; yeni hosting/web yüzeyi ve port yönetimi getirirdi. `pidof dotnet` tek başına reddedildi; yanlış dotnet process'i durumunda daha az açıklayıcı olurdu. Kafka/DB/ES bağımlılıklarını liveness'a bağlamak reddedildi; geçici dış bağımlılık kesintileri process restart sebebi olmamalı.
- **Etki:** Yalnız `k8s/31-worker.yaml` ve `k8s/32-logindexer.yaml` liveness probe alanları etkilenir. Uygulama runtime kodu değişmez.
- **Durum:** ⏳ İnceleme bekliyor

## D-011 — 2026-06-12 — Kubernetes failover accepts terminal recovery paths
- **Bağlam:** Faz 4 kapanışında worker pod'u step 2 çalışırken öldürüldüğünde run kaybolmuyor; zamanlamaya göre ya redelivery ile `Completed` oluyor ya da zombi temizleyici yolu ile `Failed` olup tamamlanmış önceki adımlar `Compensated` ediliyor.
- **Karar:** Faz 4 kapanış kriteri iki terminal sonucu da kapsar: pod kill altında run kaybolmamalı; ya redelivery ile `Completed` ya da zombi yolundan `Failed` + `Compensated` bitmelidir.
- **Alternatifler:** Stale step'in devralan worker'da yeniden çalıştırılması reddedildi. Bu seçenek 2.6'da kapatılan duplicate-execution yarış penceresini geri açar; at-most-once adım çalıştırma garantisi, run kurtarma estetiğinden önceliklidir.
- **Etki:** Kod davranışı değişmez. `.ai/BACKLOG.md` Faz 4 kapanış metni ve `k8s/README-k8s.md` failover demo açıklaması netleştirilir.
- **Durum:** ✅ Onaylandı

## D-012 — 2026-06-16 — Metrics/Grafana kapsam dışı
- **Bağlam:** Faz 5'te Grafana dashboard JSON'ları planlanmıştı. Ancak mevcut workload run-based, düşük frekanslı ve çok adımlı; temel gözlem soruları run timeline'ı, step durumu, retry/DLQ ve compensation zinciri etrafında dönüyor.
- **Karar:** Metrics/Grafana kapsam dışı bırakıldı. Bu workload için run-bazlı timeline gözlemi Elasticsearch ile karşılandı; metric katmanı mevcut sorulara yeni cevap getirmiyor.
- **Alternatifler:** `prometheus-net` + Grafana dashboard eklemek düşünüldü; yaklaşık yarım günlük iş ile throughput, latency ve lag panelleri üretilebilirdi. Reddedildi, çünkü mülakat/öğrenme değeri marjinal ve sistemin zaten gösterdiği reliability kararlarına anlamlı yeni kanıt eklemiyor.
- **Etki:** Kod davranışı değişmez. `.ai/BACKLOG.md` içinde 5.4 kapsam dışı olarak kapatılır; README deliberately-out-of-scope listesi logs-first observability kararını açıklar. İleride yük profili değişirse bu karar yeniden açılır.
- **Durum:** ⏳ İnceleme bekliyor
