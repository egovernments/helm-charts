# Partner entry helmfile

`helmfile.yaml.gotmpl` here is the entry point of a partner's deployment repo: it reads the partner's
environment files and loads the DIGIT SaaS master helmfile (`../helmfile.yaml.gotmpl`) from this repo
at the environment's `deployment.helm-charts-ref`.

**Partners: start from the partner template in DIGIT-DevOps**, which contains this file plus an example
environment, secrets file and the documentation (setup, manual helmfile and Argo CD deployment, FAQ):

https://github.com/egovernments/DIGIT-DevOps/tree/master/saas-partner-template

This copy is the tested source: the `products-check` workflow renders it on every change to the
helmfiles. When it changes, update the template's copy in DIGIT-DevOps too.
