# Stres testinde çıkan iki sorun

İlk benchmark'larda her şey iyi görünüyordu: İstanbul'a yayılmış 20.000 araçta en yakın
10 araç sorgusu ortalama 17 µs sürüyordu, hedef 5 ms. Sonra "bunu limitine zorlasak ne
olur" diye birkaç senaryo yazdım ve iki yerde duvara tosladım.

Bütün sayılar Windows'taki makinemden (Ryzen 7 5700X) ve ortalama. p99 burada
ölçülemiyor, çünkü Go'nun saati bu makinede yarım milisaniyelik adımlarla ilerliyor. Yani
gerçek kuyruk gecikmesi büyük ihtimalle bu sayılardan daha kötü.

## Sorun 1: araçlar bir yere yığılınca sorgu çöküyor

Aynı 20.000 aracı giderek küçülen bir alana sıkıştırdım:

| Alan | Sorgu başına |
| --- | --- |
| 0.3° (normal şehir) | 17 µs |
| 0.05° | 0.2–0.3 ms |
| 0.01° (~1 km) | 3.5–4.5 ms |
| 0.002° (~200 m) | 8–9 ms |

Son satırda ortalama bile hedefin üstünde. Bir havalimanı çıkışı ya da konser sonrası
stadyum önü tam olarak böyle bir durum, yani uç bir senaryo değil.

**Ne olduğunu düşünüyorum:** `Nearest`, taradığı hücrelerdeki her aracın mesafesini
hesaplıyor, hepsini bir listeye koyuyor ve sonra tüm listeyi sıralıyor. Durma koşulu
yüzünden de en az 7 hücreye (merkez ve ilk halka) bakmadan duramıyor. 20.000 araç bu 7
hücrenin içindeyse her sorgu 20.000 mesafe hesaplıyor ve 20.000 elemanlık bir listeyi
sıralıyor, hem de iki kez: bir kez döngünün içinde, bir kez sonda. Bunu kodu okuyarak
çıkardım. Sayılar da buna uyuyor, maliyet hücredeki araç sayısıyla birlikte artıyor.

**Emin olmadığım şey:** Zamanın asıl nereye gittiğini bilmiyorum. Sıralama mı, mesafe
hesabı mı, yoksa her araç için `byID` map'ine yapılan ikinci bakış mı? Profil
çıkarmadım. Üçü de aday ve hangisini düzelteceğim buna bağlı.

**Deneyeceklerim, sırayla:**

1. **Önce pprof.** Tahminle kod değiştirmek istemiyorum. `HotCell/span=0.002` için CPU
   profili çıkarıp sıcak yolu göreceğim.
2. **Tam sıralama yerine boyutu k olan bir heap.** Sadece en yakın 10 aracı tutar,
   20.000'i sıralamaz. Profilde sıralama öne çıkarsa en ucuz kazanç bu olur. *İşe
   yaramazsa* sorun sıralama değil, adayları gezmek demektir. O zaman 3'e geçerim.
3. **Konumu hücrenin içinde tutmak.** Hücre şu an sadece araç ID'lerini tutuyor ve her
   ID için ayrı bir map araması yapılıyor. Konum dilim içinde dursaydı bellekte sırayla
   gezilirdi. *İşe yaramazsa* sorun veri yapısında değil, gezilen araç sayısında
   demektir. Hangi yapıyı kullanırsam kullanayım 20.000 aracı gezmek pahalı kalır.
4. **Sıcak hücreyi bölmek.** Kalabalık hücreyi daha ince çözünürlüğe bölersek sorgu 7
   dev hücre yerine 7 küçük hücreye bakar. Bu zaten 4. kilometre taşının planında vardı.
   Ama o noktada kod epey karmaşıklaşıyor, o yüzden 1–3 yetiyorsa bunu erteleyeceğim.

**Hiçbiri yetmezse:** Sorgunun kendisini değiştirmek gerekecek. Örneğin yoğun bölgede
yarıçapı otomatik küçültmek ya da en fazla N aday gezip "yaklaşık en yakın 10" döndürmek.
Bu tam doğruluktan vazgeçmek demek. Dispatch için kabul edilebilir olabilir ama brute
force testleri o zaman başka bir şeyi doğrulamak zorunda kalır. Bu yüzden son çare.

## Sorun 2: çok sorgu gelince konum güncellemeleri yavaşlıyor

Tek bir yazıcı goroutine'i durmadan konum güncellerken, aynı anda okuyucuları da
durmadan sorgu attırdım:

| Okuyucu | Sorgu/s | Güncelleme/s |
| --- | --- | --- |
| 16 | ~143k | 9k–19k |
| 64 | ~210k | ~3.3k |

Hedef saniyede 20.000 güncelleme. Okuyucu sayısı arttıkça yazıcı neredeyse duruyor.
Yazıcılar kendi başına sorun değil: okuyucu yokken 16 yazıcı bile saniyede 2.5 milyon
güncelleme yapabiliyor.

Şunu da söylemek lazım: saniyede 200 bin en-yakın-araç sorgusu gerçekçi değil. Bir
şehirdeki dispatch bunun çok altında kalır. Yani bu "şu an patlıyor" değil, "sınırın
burada olduğunu biliyoruz" türünden bir bulgu.

**Ne olduğunu düşünüyorum:** İlk aklıma gelen kilit. Okuma ve yazma aynı `RWMutex`'i
paylaşıyor, ve yazıcı her güncellemede o an içeride olan bütün okuyucuların çıkmasını
bekliyor.

**Emin olmadığım şey:** Aslında ikinci bir açıklama da var ve bunu ayırt etmedim. 16
çekirdekte 64 meşgul okuyucu varken yazıcı goroutine'i CPU'dan payını alamıyor
olabilir. Yani sorun kilit değil, düpedüz sıra bekleme olabilir. Ayrıca 16 okuyucuda
sonuç iki çalıştırmada 9k ile 19k arasında gidip geldi. Bu kadar oynak olması da bir
şeylerin tam anlaşılmadığını gösteriyor.

**Deneyeceklerim:**

1. **Hangisi olduğunu ayırt etmek.** Okuyucu sayısını 15'e çekip yazıcıya boş bir
   çekirdek bırakacağım ve mutex/block profili çıkaracağım. Boş çekirdekle düzeliyorsa
   sorun CPU payı, düzelmiyorsa kilit.
2. **Güncellemeleri toplu uygulamak.** Kilidi her konum için değil, örneğin her 500 konum
   için bir kez almak. NATS'tan gelen veri zaten toplu gelecek, yani bu doğal bir
   değişiklik. *İşe yaramazsa* sorun kilit alma sıklığı değil, kilidin içinde geçen süre
   demektir.
3. **İndeksi bölgelere ayırmak (shard).** Her bölgenin kendi kilidi olur. İstanbul'un bir
   ucundaki sorgu öbür ucundaki güncellemeyi bekletmez. Bu da 4. kilometre taşında vardı.

**Hiçbiri yetmezse:** Okuma ve yazmayı tamamen ayırmak gerekir. Okuyucular indeksin
değişmeyen bir kopyasına bakar, yazıcı arka planda yeni kopyayı hazırlayıp belli
aralıklarla değiştirir. Okuyucular birkaç milisaniye eski veri görür, kilit sorunu biter.
Ama bellek ikiye katlanır ve kopyalama maliyeti çıkar. Bunu ölçmeden önermem.

## Şimdilik karar

Önce Sorun 1'e bakacağım, çünkü o gerçekçi bir senaryoda hedefi zaten aşıyor. Sorun 2
daha uç bir yükte çıkıyor ve muhtemelen toplu ingest ile kendiliğinden hafifleyecek. İlk
adım ikisinde de aynı: tahmin etmeyi bırakıp profil çıkarmak.

## Ne denedim, ne oldu

Aynı gün denedim. Her adımdan sonra aynı benchmark'ları 5 kez çalıştırıp medyanlara
baktım. Her adımda brute force testleri de geçti.

**Profil tahminimi kısmen doğruladı.** En kötü senaryoda (200 m'ye 20k araç) süre
şöyle dağılıyordu:

- Sıralama: sürenin %41'i, yani sorgunun yarısından fazlası.
- GC: %17. Bunu hiç tahmin etmemiştim. Her sorgu 20k adayı bir listeye koyduğu için
  6.4 MB ayırıyormuş.
- Mesafe hesabı: %16.

**1. Heap.** Sıralama ve GC birlikte gitti. Sorgu başına ayırılan bellek 6.4 MB'tan
1.5 KB'a indi. Süre 8.4 ms'den 2.2 ms'ye düştü.

**2. Mesafe hesabı.** Bu plandaki listede yoktu. Heap'ten sonra profil çıkarınca
zamanın üçte ikisinin mesafe hesabında olduğunu gördüm. Bakınca fonksiyonun gereksiz iş
yaptığı ortaya çıktı: aynı sinüsü iki kez hesaplıyordu, sorgu boyunca sabit kalan
kosinüsü her araç için yeniden hesaplıyordu, ve her aday için `asin`/`sqrt` çalıştırıyordu.
Haversine ara değeri mesafeyle aynı sırada artıp azaldığı için karşılaştırmaları onunla
yapıp metreye sadece sonuçları çevirdim. 2.2 ms'den 1.6 ms'ye indi.

**3. Konumları hücrenin içine almak.** Sonra sürenin ~%40'ı map aramasına kalmıştı.
Konumları hücre başına bir dilime koyunca 1.6 ms'den 0.68 ms'ye indi. Asıl sürpriz büyük
filodaydı: 1M araçta sorgu 317 µs'den 42 µs'ye düştü. Sanırım veriler artık bellekte
sıralı durduğu için CPU önbelleği işini yapabiliyor, ama bunu ayrıca ölçmedim. Bunun bir
bedeli var: araç hücreden çıkınca yerine o hücrenin son aracı taşınıyor ve taşınan aracın
kaydı da güncellenmeli. Bunu unutursam indeks sessizce bozulur. Bunun için ayrı bir test
yazdım. O satırı silip denedim, test hemen patladı.

| Senaryo | Başta | Şimdi |
| --- | --- | --- |
| 200 m'ye 20k araç | 8.4 ms | 0.68 ms |
| 1 km'ye 20k araç | 3.8 ms | 0.34 ms |
| 1M araç | 519 µs | 42 µs |
| Normal şehir (20k) | 18 µs | 6.3 µs |

**Sorun 2 de büyük ölçüde kendiliğinden çözüldü.** Sorgular kısalınca kilit de daha kısa
tutuluyor. 16 okuyucuda hem sorgu sayısı arttı (143k → 335k/s) hem de güncelleme sayısı
hedefe ulaştı (~21k/s). 64 okuyucuda hâlâ 10k–16k/s civarında, ama orada saniyede 700k
sorgu var ve bu gerçekçi değil. Kilit mi yoksa CPU payı mı sorusunu hâlâ ayırt etmedim.
Bunun için de hâlâ bir sebep yok.

**Hâlâ duran sorun:** Maliyet hâlâ yerel yoğunlukla doğrusal artıyor, sadece eğim
düştü. Hesaba göre bugünkü en kötü senaryonun ~7 katı yoğunlukta ortalama yine 5 ms'ye
çıkar, p99 daha erken çıkar. Bunun kalıcı çözümü hücre bölme ve o 4. kilometre taşında.
p99'u da hâlâ ölçemedim, Linux lazım.

## Kapanış: Nearest doğru mu

Milestone 1'i kapatmadan önce indekse bir de "doğru mu" diye baktım. Hız tarafında işler
iyiydi, ama bir şey içimi rahatsız ediyordu: Nearest'in ne zaman duracağına karar veren
formül düz bir altıgen ızgarası için çıkarılmıştı, küre için değil. Başına 0.9 diye bir
güvenlik payı koymuştum. O 0.9'u nereden bulduğumu açıkçası hatırlamıyordum. Bütün
brute-force testleri geçiyordu, ama rastgele noktaların doğru çıkması formülün doğru
olduğunu göstermez.

**Önce formülü kendi başına sınadım.** Her çözünürlükte binlerce sorgu noktası için
formülün tahminini gerçek sınırla karşılaştırdım. Çoğu yerde tutuyordu, ama
pentagonların çevresinde ve ikosahedron yüzlerinin sınırında kontrollerin %0.08–0.4'ünde
gerçek mesafeyi %7'ye kadar fazla tahmin ediyordu. Fazla tahmin, aramanın erken durması
demek.

**Sonra bunu gerçek bir hataya çevirmeye çalıştım.** İlk denemede hiçbir şey bulamadım ve
bir an "belki pratikte hiç olmuyordur" diye düşündüm. Örnekleri pentagonların yakınına
çekince res 10'da 5 durum çıktı: sorgu yanlış aracı döndürüyordu. Doğru araç döndürülenden
daha yakındı, ama aranmayan halkadaydı. Yani eski kod ara sıra sessizce yanlış cevap
veriyordu. Bu `TestNearestWhereHeuristicFails` testi oldu.

**Çözüm:** Durma koşulunu tahmin yerine kanıtlanabilir bir alt sınıra bağladım. Bir
sonraki halkadaki hücrelerin kenarlarına olan en kısa küresel mesafe, diskin dışındaki
her aracın sorgudan en az o kadar uzakta olduğunu garanti ediyor. Kanıtı ve dayandığı üç
varsayım ADR'de. Varsayımları da kontrol ettim: 2.4M noktanın hepsi kendi hücresinin
sınırları içindeydi. Eski formül hâlâ duruyor, ama sadece "kesin sınırı hesaplamaya değer
mi" sorusu için.

**Bedeli:** Normal sorgu yaklaşık 4 kat yavaşladı. Res 9'da ortalama 6 µs'den 24 µs'ye,
p99 14 µs'den 40 µs'ye çıktı. Hot cell'ler neredeyse değişmedi. 5 ms hedefinin yanında
bu hâlâ çok küçük. Hızlı ama ara sıra yanlış bir sorguyu, yavaş ama doğru bir sorguya
değiştim. Bundan pişman değilim.

**Aynı turda düzelen başka şeyler:**

- Sıralama artık cihaz saatine değil `(Epoch, Seq)`'e bakıyor. Saati bozuk bir cihaz
  kendi güncellemelerini engelleyemiyor.
- `Remove`'dan sonra gelen gecikmiş bir mesaj aracı artık geri getirmiyor. Silinen
  aracın son anahtarı tombstone olarak tutuluyor. Bunların hiç silinmediğini ve ne kadar
  bellek tuttuğunu ölçmediğimi not ediyorum.
- Testlerdeki brute-force referansı üretim kodunun mesafe fonksiyonunu kullanıyordu.
  Mesafede bir hata olsa ikisi de aynı yanlışı yapardı. 3B vektörlerle bağımsız bir
  referans yazdım.

**Testlerin gerçekten bir şey yakaladığını nasıl bildim:** Kodun bir kopyasında bilerek
10 hata yaptım: sınırı %3 ve %20 büyüttüm, tombstone'u kaldırdım, epoch'u yok saydım,
eşitlik sırasını ters çevirdim, hücre taşımadaki düzeltmeyi sildim ve benzerleri.
9'unu testler yakaladı. Yakalanmayan tek değişiklik sınırı bir halka erken hesaplamaktı.
O sadece performansı değiştiriyor, sonucu değiştirmiyor. Bu denemelerin hepsi kopyada
yapıldı, asıl koda dokunmadım.

**Sonunda p99 da var.** Linux konteynerinde ölçtüm. Windows'ta saat 0.5 ms adımlarla
ilerlediği için orada ölçmek mümkün değildi. GC'yi kapatınca p99 biraz düştü (res 9'da
40 µs'den 36 µs'ye), ama yükte tam tersi çıktı. Yani GC'nin etkisi küçük ve gürültüyle
aynı boyda. Rust karşılaştırmasında bunu tekrar ele alacağım.

**Hâlâ açık:**

- Tombstone'lar hiç silinmiyor.
- Yoğunluk arttıkça maliyet doğrusal artıyor. Bu milestone 4'te hücre bölmeyle çözülecek.
- Res 10'da 20 km'lik boş bir alan sorgusu ~3 ms sürüyor.
- 4 CPU'da okuyucular durmadan çalışırken tek tek `Update` yapan yazıcı 20k/s'ye
  yetişemiyor. Ingest `Apply` ile toplu yazmalı.
- 8 GB'lık hedef makineyi test edemedim. VM'de toplam 7.2 GB var.

## Milestone 2: indeks gerçek bir kuyruğa bağlandı

İndeksi NATS JetStream'e, onu da İstanbul'da OSRM rotalarında giden simüle araçlara
bağladım. En çok endişelendiğim şey 20k/s değil, "kayıpsız" iddiasıydı. Bunu sayılarla
göstermek istedim: simülatörün gönderdiği, sunucunun onayladığı, stream'in sakladığı ve
consumer'ın ack'lediği mesaj sayıları birebir tutmalı. Tuttu: 1.923.236'nın dördü de.

**Yanıldığım bir yer oldu.** İlk dayanıklılık koşusunda ingest'i öldürdükten sonra
yeniden teslim sayısı 0 çıktı, muhasebede de 45 mesaj askıda kaldı. İlk düşüncem bir
hata olduğuydu. Elle tekrarlayınca 95 mesajın düzgünce yeniden teslim edildiğini gördüm.
Sorun benim betiğimdeydi: sayaçları AckWait (30 s) dolmadan okuyordum. Bekleme süresini
düzeltip baştan koşturdum.

**Bilerek bozduklarım:** Yüzde 1 oranında tekrar, eski ve geçersiz mesaj ekledim.
Ingest'in reddettikleri enjekte edilenlerle eşleşti. Testlerde birebir eşleşiyor,
yükte sadece pencere kenarından gelen 3 fark var. Kodda 8 bilinçli hata denedim, hepsini
testler yakaladı.

**Hâlâ rahatsız eden:** p99 3 ms'nin altında, ama p99.9 35–47 ms. Bu kuyruğun çoğu mesaj
stream'e girmeden önce oluşuyor. Simülatörün GC'si mi, NATS'in yazma yolu mu, ayırt
etmedim. NATS yeniden başlarken simülatör yaklaşık bir saniyelik konum üretemedi. Bunlar
JetStream'in kaybı değil, üreticinin kaybı. Ama araç gözüyle bakınca fark etmez, onu da
yazdım.

## Milestone 3: 1.000 istemci rahat, 10.000 değil

Gateway 1.000 istemcide saniyede 420.000 araç olayı gönderiyor, üreticiden istemciye
p99 21 ms. 10.000 istemcide ise akışın gerisine düşüyor. Profil önce tek goroutine'lik
broadcast döngüsünü gösterdi: her konum için ~170 istemcinin üyelik map'ine bakılıyordu.
Ters indeksle döngü yarıya indi, ama darboğaz bu sefer yazma syscall'larına kaydı. NATS
kesintisi testinde de, kesinti sırasında yayınlanan konumların
kütüphanedeki bir yarış yüzünden ya hepsinin geldiği ya hiçbirinin gelmediği çıktı.
