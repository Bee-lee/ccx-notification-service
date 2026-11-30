---
layout: page
nav_order: 6
---

# Notification templates

The templates used to send emails and other notifications to customers are stored in the [notifications-backend](https://github.com/RedHatInsights/notifications-backend/) repository. The ones used for this service are:

- email: [common-template/src/main/resources/templates/email/AdvisorOpenshift](https://github.com/RedHatInsights/notifications-backend/tree/master/common-template/src/main/resources/templates/email/AdvisorOpenshift)
- drawer: [common-template/src/main/resources/templates/drawer/AdvisorOpenshift](https://github.com/RedHatInsights/notifications-backend/tree/master/common-template/src/main/resources/templates/drawer/AdvisorOpenshift)

The email lists all the events of the message with their total risk, from Low to Critical. notifications-backend sets the severity of the event from the highest total risk in the message, and users can choose in their notification settings which severities they want to get.
