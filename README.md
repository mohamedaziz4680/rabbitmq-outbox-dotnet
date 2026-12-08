# Transactional Outbox with RabbitMQ — خدمة خلفية موثوقة

<div dir="rtl">

مشروع تجريبي بيوضح إزاي تبعت رسائل لـ RabbitMQ من غير ما تفقد رسالة ولا تبعت رسالة مش موجودة. البيانات كلها وهمية.

## المشكلة

لو كتبت في قاعدة البيانات وبعدين نشرت على الـ broker، ممكن النشر يفشل فتضيع الرسالة. ولو نشرت الأول وبعدين الحفظ فشل، تبقى بعتت رسالة عن حاجة مش موجودة.

الحل: **Transactional Outbox**. الحدث بيتكتب في نفس الـ transaction مع التغيير نفسه، وخلفية بتقرأ الجدول وتنشر، وبتعلّم السطر كـ منشور بعد ما الـ broker يأكّد.

## اللي المشروع بيغطيه

- **Outbox**: صف الحدث في نفس `SaveChanges` بتاع العملية (transaction واحد).
- **النشر مع تأكيد**: السطر ما بيتعلّمش كمنشور غير بعد نجاح النشر، ولو فشل بيتسجل عدد المحاولات ورسالة الخطأ.
- **استهلاك idempotent**: جدول رسائل معالَجة بيمنع تنفيذ نفس الرسالة مرتين لو الـ broker أعاد تسليمها.
- **إعادة محاولة ثم Dead Letter**: رسالة بتفشل بتترجع بعدد محاولات في الهيدر، وبعد 3 محاولات بتروح على `notifications.dead`.
- **بيشتغل من غير broker**: الخدمة بتفضل شغالة والرسائل بتستنى في الـ Outbox لحد ما RabbitMQ يرجع.

## إثبات إن الـ Outbox بيحمي الرسائل

شغّلنا الـ API من غير RabbitMQ أصلاً، وأنشأنا إشعار، وبعدين شغّلنا النشر:

```
قبل:  [{"type":"notification.created","processedAt":null,"attempts":0,"lastError":null}]
بعد:  [{"processedAt":null,"attempts":1,"lastError":"None of the specified endpoints were reachable"}]
```

الرسالة فضلت محفوظة، والمحاولة اتسجلت. لما الـ broker يرجع، الخلفية بتنشرها لوحدها.

## التشغيل

```bash
docker compose up -d          # RabbitMQ + لوحة إدارة على http://localhost:15672
dotnet run --project src/Notifications.Api
# http://localhost:5000/swagger
```

```bash
curl -X POST http://localhost:5000/notifications -H 'Content-Type: application/json' \
  -d '{"recipient":"demo@example.com","channel":"email","message":"تم إنشاء الحساب"}'
# {"id":"73b4...","outboxId":"dc16..."}
```

`POST /outbox/drain` ينشر فورًا بدل ما تستنى الخلفية، و`GET /outbox` بيوريك حالة كل رسالة.

## المعمارية

```
Notifications.Core            الحدث، سطر الـ Outbox، الناشر، المستهلك idempotent — من غير أي اعتمادية على RabbitMQ
Notifications.Infrastructure  EF Core + SQLite، RabbitMqBus (publisher confirm)، الخدمات الخلفية
Notifications.Api             Minimal API + Swagger
Notifications.Tests           اختبارات النمط بالكامل من غير broker
```

## الاختبارات

```bash
dotnet test
```

4 اختبارات: كتابة الإشعار وسطر الـ Outbox مع بعض، النشر بيعلّم السطر، فشل النشر بيسجل المحاولة ويسيب السطر معلّق، والرسالة المكررة بتتعالج مرة واحدة.

## ملاحظات

- الـ `INotificationSender` بيطبع في اللوج. استبداله بإيميل أو SMS هو التغيير الوحيد المطلوب للإنتاج.
- SQLite للتجربة؛ نفس الكود بيشتغل على SQL Server بتغيير الـ provider.

</div>
