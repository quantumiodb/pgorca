//	Greenplum Database
//	Copyright (C) 2018 VMware, Inc. or its affiliates.

#include "naucrates/dxl/CCostModelConfigSerializer.h"

#include "gpos/common/CAutoRef.h"

#include "gpdbcost/CCostModelParamsPG.h"
#include "naucrates/dxl/xml/CXMLSerializer.h"
#include "naucrates/dxl/xml/dxltokens.h"

using namespace gpdxl;
using gpos::CAutoRef;

void
CCostModelConfigSerializer::Serialize(CXMLSerializer &xml_serializer) const
{
	xml_serializer.OpenElement(
		CDXLTokens::GetDXLTokenStr(EdxltokenNamespacePrefix),
		CDXLTokens::GetDXLTokenStr(EdxltokenCostModelConfig));
	xml_serializer.AddAttribute(
		CDXLTokens::GetDXLTokenStr(EdxltokenCostModelType),
		m_cost_model->Ecmt());
	xml_serializer.AddAttribute(
		CDXLTokens::GetDXLTokenStr(EdxltokenSegmentsForCosting),
		m_cost_model->UlHosts());

	xml_serializer.OpenElement(
		CDXLTokens::GetDXLTokenStr(EdxltokenNamespacePrefix),
		CDXLTokens::GetDXLTokenStr(EdxltokenCostParams));

	const gpopt::ICostModelParams *params = m_cost_model->GetCostModelParams();
	for (ULONG id = 0; id < gpdbcost::CCostModelParamsPG::EcpSentinel; id++)
	{
		const gpopt::ICostModelParams::SCostParam *param =
			params->PcpLookup(id);
		GPOS_ASSERT(nullptr != param);

		xml_serializer.OpenElement(
			CDXLTokens::GetDXLTokenStr(EdxltokenNamespacePrefix),
			CDXLTokens::GetDXLTokenStr(EdxltokenCostParam));
		xml_serializer.AddAttribute(CDXLTokens::GetDXLTokenStr(EdxltokenName),
									params->SzNameLookup(id));
		xml_serializer.AddAttribute(CDXLTokens::GetDXLTokenStr(EdxltokenValue),
									param->Get());
		xml_serializer.AddAttribute(
			CDXLTokens::GetDXLTokenStr(EdxltokenCostParamLowerBound),
			param->GetLowerBoundVal());
		xml_serializer.AddAttribute(
			CDXLTokens::GetDXLTokenStr(EdxltokenCostParamUpperBound),
			param->GetUpperBoundVal());
		xml_serializer.CloseElement(
			CDXLTokens::GetDXLTokenStr(EdxltokenNamespacePrefix),
			CDXLTokens::GetDXLTokenStr(EdxltokenCostParam));
	}

	xml_serializer.CloseElement(
		CDXLTokens::GetDXLTokenStr(EdxltokenNamespacePrefix),
		CDXLTokens::GetDXLTokenStr(EdxltokenCostParams));

	xml_serializer.CloseElement(
		CDXLTokens::GetDXLTokenStr(EdxltokenNamespacePrefix),
		CDXLTokens::GetDXLTokenStr(EdxltokenCostModelConfig));
}

CCostModelConfigSerializer::CCostModelConfigSerializer(
	const gpopt::ICostModel *cost_model)
	: m_cost_model(cost_model)
{
}
