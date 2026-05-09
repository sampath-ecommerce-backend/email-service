package com.sampath.emailservice.dtos;

import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
public class SendEmailDTO {
    private String email;
    private String body;
    private String subject;

}

