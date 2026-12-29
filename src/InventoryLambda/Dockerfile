FROM public.ecr.aws/lambda/provided:al2023
WORKDIR /var/task
COPY src/InventoryLambda/bin/Release/net9.0/linux-x64/publish/ .
ENV DOTNET_SYSTEM_GLOBALIZATION_INVARIANT=1
ENTRYPOINT ["/var/task/bootstrap"]
