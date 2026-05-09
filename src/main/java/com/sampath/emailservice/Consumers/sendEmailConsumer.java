package com.sampath.emailservice.Consumers;


import com.sampath.emailservice.dtos.SendEmailDTO;
import com.sampath.emailservice.util.EmailUtil;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.databind.ObjectMapper;

import javax.mail.Authenticator;
import javax.mail.PasswordAuthentication;
import javax.mail.Session;
import java.util.Properties;

@Component
public class sendEmailConsumer {

    private ObjectMapper mapper;

    public sendEmailConsumer(ObjectMapper mapper) {

        this.mapper = mapper;

    }

    @KafkaListener(topics = "sendEmailEvent",groupId = "emailServiceGroup")
    public void handleSendEmailEvent(String message) {

        SendEmailDTO event = mapper.convertValue(message, SendEmailDTO.class);

        String email = event.getEmail();
        String subject = event.getSubject();
        String body = event.getBody();
        Properties props = new Properties();
        props.put("mail.smtp.host", "smtp.gmail.com"); //SMTP Host
        props.put("mail.smtp.socketFactory.port", "465"); //SSL Port
        props.put("mail.smtp.socketFactory.class",
                "javax.net.ssl.SSLSocketFactory"); //SSL Factory Class
        props.put("mail.smtp.auth", "true"); //Enabling SMTP Authentication
        props.put("mail.smtp.port", "465"); //SMTP Port

        String mailUsername = System.getenv("MAIL_USERNAME");
        String mailPassword = System.getenv("MAIL_PASSWORD");

        Authenticator auth = new Authenticator() {
            //override the getPasswordAuthentication method
            protected PasswordAuthentication getPasswordAuthentication() {
                System.out.println("Email Sent");
                return new PasswordAuthentication(mailUsername, mailPassword);
            }
        };

        Session session = Session.getDefaultInstance(props, auth);
        System.out.println("Session created");
        EmailUtil.sendEmail(session, email,subject, body);



    }
}
